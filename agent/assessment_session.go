package agent

import (
	"context"
	"log"

	"github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
)

// Assessment build: every agent session is created by newAgentSession, which
// gives the role a fixed, named tool list and nothing else. A role with no row
// gets an empty list. The list is never nil: a nil list makes the SDK hand out
// its unconfined file and shell tools.

const (
	roleNone    = ""
	roleWorker  = "worker"
	rolePlanner = "planner"
	roleGoals   = "goals"
)

var assessmentTools = map[string][]string{
	roleWorker: {
		"Read", "LS", "TodoWrite", "record_fact", "report_finding", "list_findings",
		"list_facts", "node_detail", "graph_overview", "list_assets",
	},
	rolePlanner: {
		"graph_overview", "list_findings", "list_facts", "node_detail", "expand_digest", "list_goals",
		"get_worker_output", "get_worker_trace", "search_all_worker_traces", "add_intent",
		"prove_goal", "report_finding", "list_assets", "Read", "LS", "Glob", "Grep", "TodoWrite",
	},
	roleGoals: {"set_goals", "set_constraints"},
}

var confinedFileTools = map[string]bool{"Read": true, "LS": true, "Glob": true, "Grep": true}

// agentSession names the role of a session and where its tools come from: impl
// holds the role's own tool implementations (the ToolSet's tools), workBase the
// data directory the confined file tools open the run directory under; a
// worker's exchanges and taskID are where its WebFetch stores its exchanges.
type agentSession struct {
	role      string
	impl      []actool.CoreTool
	workBase  string
	exchanges exchangeStore
	taskID    int64
}

// assessmentToolList builds the role's tools by name. Any name it cannot build
// leaves the session with no tools at all.
func assessmentToolList(spec agentSession, todos *actool.TodoStore) []actool.CoreTool {
	out := []actool.CoreTool{}
	names, ok := assessmentTools[spec.role]
	if !ok {
		return out
	}
	byName := map[string]actool.CoreTool{}
	for _, t := range spec.impl {
		if t != nil && !confinedFileTools[t.Name()] {
			byName[t.Name()] = t
		}
	}
	if spec.workBase != "" {
		for _, t := range defaultTools(spec.workBase) {
			if confinedFileTools[t.Name()] {
				byName[t.Name()] = t
			}
		}
	}
	if todos == nil {
		todos = actool.NewTodoStore()
	}
	byName["TodoWrite"] = todos.Tool()
	for _, n := range names {
		t, ok := byName[n]
		if !ok {
			log.Printf("[tools] %s: no implementation for %s, the session gets no tools", spec.role, n)
			return []actool.CoreTool{}
		}
		out = append(out, guardPanic(t))
	}
	if spec.role == roleWorker && manifestFetch != nil && spec.exchanges != nil && spec.taskID > 0 {
		out = append(out, guardPanic(manifestFetch.tool(spec.exchanges, spec.taskID)))
	}
	return out
}

// allowOnlyHooks is the first pre-tool-use hook: a call whose tool name is not
// in the role's row is blocked before any other hook or the tool runs.
type allowOnlyHooks struct {
	allowed map[string]bool
	inner   harness.HookRunner
}

func (h allowOnlyHooks) PreToolUse(ctx context.Context, name string, input []byte) (bool, string, []byte) {
	if !h.allowed[name] {
		return true, "tool " + name + " is not available to this agent", nil
	}
	if h.inner != nil {
		return h.inner.PreToolUse(ctx, name, input)
	}
	return false, "", nil
}

func (h allowOnlyHooks) PostToolUse(ctx context.Context, name string, input, result []byte, isErr bool) {
	if h.inner != nil {
		h.inner.PostToolUse(ctx, name, input, result, isErr)
	}
}

func (h allowOnlyHooks) Stop(ctx context.Context, messages []llm.Message) (bool, []string, string) {
	if h.inner != nil {
		return h.inner.Stop(ctx, messages)
	}
	return false, nil, ""
}

func assessmentOptions(spec agentSession, opts agentcore.Options) agentcore.Options {
	opts.Tools = assessmentToolList(spec, opts.Todos)
	allowed := map[string]bool{}
	for _, t := range opts.Tools {
		allowed[t.Name()] = true
	}
	opts.Hooks = allowOnlyHooks{allowed: allowed, inner: opts.Hooks}
	opts.Compactor = nil
	opts.DeferredTools = nil
	opts.UnlockSet = nil
	opts.EnableWebFetch = false
	opts.EnableWebSearch = false
	opts.Skills = nil
	opts.Plan = nil
	opts.Memory = nil
	opts.Todos = nil
	opts.AskUser = nil
	opts.DisableBackgroundTasks = true
	opts.BashEnv = nil
	return opts
}

func newAgentSession(spec agentSession, opts agentcore.Options) *agentcore.Session {
	return agentcore.NewSession(assessmentOptions(spec, opts))
}

// runAgentSession is agentcore.Run over newAgentSession.
func runAgentSession(ctx context.Context, spec agentSession, opts agentcore.Options, input string) (string, error) {
	s := newAgentSession(spec, opts)
	defer s.Close()
	var text string
	var rerr error
	for ev, err := range s.Prompt(ctx, input) {
		if err != nil {
			return "", err
		}
		if ev.Kind == harness.KindResult && ev.Terminal != nil {
			text = ev.Terminal.Text
			if ev.Terminal.Err != nil {
				rerr = ev.Terminal.Err
			}
		}
	}
	return text, rerr
}

// captureRunAs is captureRun for a session with a role.
func captureRunAs(ctx context.Context, spec agentSession, opts agentcore.Options, input string, emit func(db.Activity)) (string, harness.TerminalReason, error) {
	s := newAgentSession(spec, opts)
	defer s.Close()
	return captureRunSession(ctx, s, input, emit)
}

// assessmentToolAugment replaces ToolAugment in AugmentTools: no skill or MCP
// tool is added and no MCP server is connected.
func assessmentToolAugment() ToolAugmentFunc { return nil }

// assessmentNoaAllowed replaces the switch in enableNoa: noa is never enabled,
// so no Compactor is installed without the Compress tool it expects.
func assessmentNoaAllowed(func() bool) bool { return false }
