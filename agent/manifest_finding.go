package agent

import (
	"encoding/json"
	"errors"
	"maps"

	actool "github.com/Autumn-27/norma/tool"
)

// Assessment build: with a manifest loaded, report_finding must name the
// fetch exchanges of its own task that prove the finding, and the finding's
// service, host and port are those exchanges' (db.RecordFindingTx). The
// model's asset_ids are not stored then: they are model-written targets. With
// no manifest the tool is upstream's, unchanged.

const maxFindingExchanges = 64

const findingExchangeIDsDescription = "required: the exchange ids (from WebFetch results) of this task that prove the finding, " +
	"all on one service. A finding without one, with an id of another task, or with an unknown id is refused. " +
	"The finding's service, host and port are taken from these exchanges; asset_ids are ignored."

type fetchBoundTool struct {
	actool.CoreTool
	schema map[string]any
}

func (t fetchBoundTool) InputSchema() map[string]any { return t.schema }

// fetchBoundFinding returns report_finding with exchange_ids required when a
// manifest is loaded, and tl itself otherwise.
func fetchBoundFinding(tl actool.CoreTool) actool.CoreTool {
	if manifestFetch == nil {
		return tl
	}
	schema := maps.Clone(tl.InputSchema())
	props := maps.Clone(schema["properties"].(map[string]any))
	props["exchange_ids"] = map[string]any{"type": "array", "items": map[string]any{"type": "integer"}, "minItems": 1, "description": findingExchangeIDsDescription}
	schema["properties"] = props
	required, _ := schema["required"].([]string)
	schema["required"] = append(append([]string{}, required...), "exchange_ids")
	return fetchBoundTool{CoreTool: tl, schema: schema}
}

// findingExchangeIDs reads the exchange ids a report_finding call names. It
// returns no asset ids: with a manifest the target comes from the exchanges.
func findingExchangeIDs(in json.RawMessage) (ids, assets []int64, err error) {
	var a struct {
		ExchangeIDs []json.RawMessage `json:"exchange_ids"`
	}
	if json.Unmarshal(in, &a) != nil || len(a.ExchangeIDs) == 0 || len(a.ExchangeIDs) > maxFindingExchanges {
		return nil, nil, errors.New("report_finding refused: name the exchange_ids (from WebFetch results) of this task that prove the finding; the finding was NOT registered")
	}
	for _, raw := range a.ExchangeIDs {
		id := pid(raw)
		if id <= 0 {
			return nil, nil, errors.New("report_finding refused: exchange_ids must be exchange ids from WebFetch results; the finding was NOT registered")
		}
		ids = append(ids, id)
	}
	return ids, nil, nil
}
