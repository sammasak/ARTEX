package agent

import (
	"context"
	"encoding/json"
	"iter"
	"slices"
	"sync"
	"testing"

	"github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/artex/guard"
	"github.com/Autumn-27/norma/llm"
)

// toolListProvider answers every request with a final text and records the
// tool names each request offered the model.
type toolListProvider struct {
	mu   sync.Mutex
	seen [][]string
}

func (p *toolListProvider) record(req llm.CompletionRequest) {
	names := []string{}
	for _, t := range req.Tools {
		names = append(names, t.Name)
	}
	p.mu.Lock()
	p.seen = append(p.seen, names)
	p.mu.Unlock()
}

func (p *toolListProvider) Stream(_ context.Context, req llm.CompletionRequest) iter.Seq2[llm.StreamEvent, error] {
	p.record(req)
	return func(yield func(llm.StreamEvent, error) bool) {
		for _, ev := range []llm.StreamEvent{{Type: llm.SETextDelta, Text: "done"}, {Type: llm.SEMessageDelta, StopReason: "end_turn"}} {
			if !yield(ev, nil) {
				return
			}
		}
	}
}

func (p *toolListProvider) Complete(_ context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
	p.record(req)
	return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("done")}}, "end_turn", llm.Usage{}, nil
}

// driveSite runs one production entry point of the agent package with prov as
// its model.
func driveSite(t *testing.T, site string, f hookReachFixture, prov llm.Provider) {
	t.Helper()
	switch site {
	case "worker":
		payload := map[string]any{"summary": "tool list probe"}
		intentID, err := f.ts.AddNode("intent", payload, 0, "running", "planner", nil)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(payload)
		w := NewWorker(prov, "test-model", f.workDir, nil, 0, 3)
		if _, _, err := w.Execute(f.ctx, "work#1", f.expID, nil, f.ts, &db.Node{ID: intentID, Payload: raw}, passHooks{}, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	case "planner":
		p := NewPlanner(prov, "test-model", f.workDir, nil, 0, 3)
		if _, _, err := p.Plan(f.ctx, f.expID, nil, f.ts, "probe goal", nil, passHooks{}, nil); err != nil {
			t.Fatal(err)
		}
	case "goals", "goals with an asset store":
		d := testDB(t)
		t.Cleanup(func() { _ = d.Close() })
		var as *db.AssetStore
		if site == "goals with an asset store" {
			as = d.Assets()
		}
		DecomposeGoalsWithProvider(f.ctx, prov, f.workDir, "probe goal", "", as, f.ts, f.expID, false, 0, nil)
	case "main":
		m := NewMainAgent(prov, "test-model", f.workDir, nil, 0, 3)
		if _, err := m.Chat(f.ctx, f.expID, 0, nil, f.ts, "probe goal", "status?", passHooks{}, nil, nil, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	case "chat":
		c := NewChatAgent(prov, "test-model", f.workDir, nil, 0)
		c.SetGuard(guard.New())
		if _, err := c.Chat(f.ctx, "assistant", "conv-tool-list", "hello", 3, 0, false, nil); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unknown site %q", site)
	}
}

// Each production site, with the tools it really assembles, offers the model
// exactly its role's row.
func TestAssessmentSitesOfferTheirRows(t *testing.T) {
	for _, c := range []struct {
		site string
		role string
	}{
		{"worker", roleWorker},
		{"planner", rolePlanner},
		{"goals", roleGoals},
		{"goals with an asset store", roleGoals},
		{"main", roleNone},
		{"chat", roleNone},
	} {
		t.Run(c.site, func(t *testing.T) {
			f := newHookReachFixture(t)
			prov := &toolListProvider{}
			driveSite(t, c.site, f, prov)
			want := assessmentTools[c.role]
			if want == nil {
				want = []string{}
			}
			if len(prov.seen) == 0 {
				t.Fatal("the site never called the model")
			}
			for i, got := range prov.seen {
				if !slices.Equal(got, want) {
					t.Fatalf("request %d offered %v, want exactly %v", i, got, want)
				}
			}
		})
	}
}
