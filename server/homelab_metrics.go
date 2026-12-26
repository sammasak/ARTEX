package server

import (
	"context"
	"database/sql"
	"log"

	"github.com/Autumn-27/artex/homelabmetrics"
)

// StartHomelabMetrics starts the metrics listener when ARTEX_METRICS_ADDR is
// set (homelabmetrics.Start). A failure to listen is logged, not fatal.
func StartHomelabMetrics(ctx context.Context, m *Manager) {
	var db *sql.DB
	if m != nil && m.PG() != nil {
		db = m.PG().DB
	}
	addr, err := homelabmetrics.Start(ctx, BuildVersion, db)
	switch {
	case err != nil:
		log.Printf("[metrics] %s: %v", homelabmetrics.AddrEnv, err)
	case addr != nil:
		log.Printf("[metrics] serving GET /metrics on %s", addr)
	}
}

func metricsRunStarted(taskID string) { homelabmetrics.TaskRunStarted(taskID) }

func metricsRunEnded(taskID, status string) { homelabmetrics.TaskRunEnded(taskID, status) }
