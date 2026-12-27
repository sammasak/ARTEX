package db

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"
)

// Exchanges of the manifest-bound WebFetch (homelab patch 4b, migration
// 0009_fetch_exchanges.sql).

// FetchExchange is the admitted request, written before its dial.
type FetchExchange struct {
	RunID                           string
	TaskID                          int64
	At                              time.Time
	Listener, Scheme, Host, Address string
	Port                            int
	URL                             string
}

// FetchExchangeResult is what came back. Headers and BodyPrefix are the
// target's bytes, already capped by the caller.
type FetchExchangeResult struct {
	Status      int
	Err         string
	Headers     []byte
	HeaderBytes int64
	BodyLength  int64
	BodySHA256  []byte
	BodyPrefix  []byte
}

// FetchTotals are a run's totals as its rows record them. Open counts rows
// admitted whose answer was never recorded.
type FetchTotals struct {
	Requests      int
	ResponseBytes int64
	CaptureBytes  int64
	Open          int
}

// ErrTaskArchiveFetchEvidence refuses to archive a task whose fetch exchanges
// findings may rest on: an archive deletes and renumbers the task's findings.
var ErrTaskArchiveFetchEvidence = errors.New("this task holds fetch evidence and is not archived")

func refuseArchiveWithFetchEvidenceTx(tx *sql.Tx, taskID int64) error {
	var has bool
	if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM fetch_exchanges WHERE task_id=$1)`, taskID).Scan(&has); err != nil {
		return err
	}
	if has {
		return ErrTaskArchiveFetchEvidence
	}
	return nil
}

// FetchTarget is the service, host and port a finding's exchanges reached.
type FetchTarget struct {
	Service string `json:"service"`
	Scheme  string `json:"scheme"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
}

func (s *ExplorationStore) BeginFetchExchange(ctx context.Context, ex FetchExchange) (id int64, err error) {
	err = s.db.QueryRowContext(ctx, `INSERT INTO fetch_exchanges(run_id,task_id,at,listener,scheme,host,address,port,url)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id`, ex.RunID, ex.TaskID, ex.At, ex.Listener, ex.Scheme, ex.Host, ex.Address, ex.Port, ex.URL).Scan(&id)
	return
}

func (s *ExplorationStore) FinishFetchExchange(ctx context.Context, id int64, r FetchExchangeResult) error {
	res, err := s.db.ExecContext(ctx, `UPDATE fetch_exchanges SET status=$2,error=$3,response_headers=$4,header_bytes=$5,body_length=$6,body_sha256=$7,body_prefix=$8
WHERE id=$1 AND status IS NULL`, id, r.Status, r.Err, nonNil(r.Headers), r.HeaderBytes, r.BodyLength, r.BodySHA256, nonNil(r.BodyPrefix))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return errors.New("fetch exchange not found or already finished")
	}
	return nil
}

func (s *ExplorationStore) FetchRunTotals(ctx context.Context, runID string) (t FetchTotals, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT count(*), COALESCE(sum(header_bytes+body_length),0),
COALESCE(sum(octet_length(response_headers)+octet_length(body_prefix)),0), count(*) FILTER (WHERE status IS NULL)
FROM fetch_exchanges WHERE run_id=$1`, runID).Scan(&t.Requests, &t.ResponseBytes, &t.CaptureBytes, &t.Open)
	return
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// bindFindingFetchExchangesTx binds a finding to exchanges of its own task.
// Every id must be an answered exchange of taskID in runID, and all must share one
// target; otherwise nothing is bound and the finding's transaction fails.
func bindFindingFetchExchangesTx(tx *sql.Tx, taskID, findingID int64, runID string, ids []int64) (*FetchTarget, error) {
	ids = slices.Clone(ids)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if len(ids) == 0 || taskID <= 0 || runID == "" {
		return nil, errors.New("a finding must name at least one exchange of this task")
	}
	rows, err := tx.Query(`SELECT id,listener,scheme,host,port FROM fetch_exchanges
WHERE task_id=$1 AND run_id=$3 AND id = ANY($2) AND status > 0 ORDER BY id FOR SHARE`, taskID, ids, runID)
	if err != nil {
		return nil, err
	}
	var target *FetchTarget
	found := 0
	for rows.Next() {
		var id int64
		var t FetchTarget
		if err := rows.Scan(&id, &t.Service, &t.Scheme, &t.Host, &t.Port); err != nil {
			rows.Close()
			return nil, err
		}
		found++
		if target == nil {
			target = &t
		} else if *target != t {
			rows.Close()
			return nil, errors.New("the named exchanges reach more than one service; report one finding per service")
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if found != len(ids) {
		return nil, errors.New("exchange_ids must be answered exchanges of this task in this run; an unknown id, another task's or another run's exchange is refused")
	}
	for _, id := range ids {
		if _, err := tx.Exec(`INSERT INTO finding_fetch_exchanges(finding_id,exchange_id) VALUES($1,$2)`, findingID, id); err != nil {
			return nil, err
		}
	}
	return target, nil
}
