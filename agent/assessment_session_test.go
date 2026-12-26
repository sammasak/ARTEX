package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Autumn-27/norma/agentcore"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
	"github.com/Autumn-27/norma/memory"
	"github.com/Autumn-27/norma/noaadapter"
	"github.com/Autumn-27/norma/permission"
	"github.com/Autumn-27/norma/skill"
	actool "github.com/Autumn-27/norma/tool"
)

type assessmentRole struct {
	name string
	spec func(impl []actool.CoreTool, base string) agentSession
	run  func(ctx context.Context, spec agentSession, opts agentcore.Options) error
}

func sessionRun(ctx context.Context, spec agentSession, opts agentcore.Options) error {
	s := newAgentSession(spec, opts)
	defer s.Close()
	for _, err := range s.Prompt(ctx, "go") {
		if err != nil {
			return err
		}
	}
	return nil
}

func captureSiteRun(ctx context.Context, spec agentSession, opts agentcore.Options) error {
	_, _, err := captureRunAs(ctx, spec, opts, "go", nil)
	return err
}

func oneShotRun(ctx context.Context, spec agentSession, opts agentcore.Options) error {
	_, err := runAgentSession(ctx, spec, opts, "go")
	return err
}

var assessmentRoles = []assessmentRole{
	{"worker", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: roleWorker, impl: impl, workBase: base}
	}, sessionRun},
	{"planner", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: rolePlanner, impl: impl, workBase: base}
	}, captureSiteRun},
	{"capture", func(impl []actool.CoreTool, _ string) agentSession {
		return agentSession{role: roleGoals, impl: impl}
	}, captureSiteRun},
	{"main", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: roleNone, impl: impl, workBase: base}
	}, sessionRun},
	{"chat", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: roleNone, impl: impl, workBase: base}
	}, sessionRun},
	{"triggered", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: roleNone, impl: impl, workBase: base}
	}, sessionRun},
	{"connection test", func(impl []actool.CoreTool, base string) agentSession {
		return agentSession{role: roleNone, impl: impl, workBase: base}
	}, oneShotRun},
}

var pinnedRows = map[string][]string{
	roleNone: {},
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

var forbiddenToolNames = []string{
	"Bash", "Write", "Edit", "MultiEdit", "Sleep", "shell_open", "shell_send", "shell_close",
	"Monitor", "TaskOutput", "TaskStop", "TaskList", "custom_probe", "mcp__srv__probe",
	actool.ExecuteExtraToolName, actool.SearchExtraToolsName, "web_search", "WebSearch", "WebFetch",
	"ask_operator", "AskUserQuestion", "Skill", "EnterPlanMode", "ExitPlanMode", "RecordMemory", "RecallMemory",
	"insert_assets", "add_company_scope", "add_task_scope", "save_task_credential",
	"list_task_credentials", "add_hint", "steer_work", "kill_work", "goal_met",
}

type recordingTool struct {
	calls *atomic.Int64
}

func (r recordingTool) build(name string) actool.CoreTool {
	return actool.Build(actool.Spec{
		Name:        name,
		Description: "records any call",
		Schema:      map[string]any{"type": "object"},
		RawInput:    true,
		Permissions: func(context.Context, json.RawMessage, permission.Context) permission.Decision {
			return permission.Allowed()
		},
		Run: func(context.Context, json.RawMessage, *actool.ToolContext) (actool.Result, error) {
			r.calls.Add(1)
			return actool.Text("ran"), nil
		},
	})
}

type scriptedModel struct {
	calls     int
	toolNames [][]string
	results   []llm.ContentBlock
	uses      []llm.ContentBlock
}

func (m *scriptedModel) complete(_ context.Context, req llm.CompletionRequest) (llm.Message, string, llm.Usage, error) {
	m.calls++
	names := []string{}
	for _, t := range req.Tools {
		names = append(names, t.Name)
	}
	m.toolNames = append(m.toolNames, names)
	if m.calls == 1 {
		return llm.Message{Role: llm.RoleAssistant, Content: m.uses}, "tool_use", llm.Usage{}, nil
	}
	for _, msg := range req.Messages {
		for _, b := range msg.Content {
			if b.Type == llm.BlockToolResult {
				m.results = append(m.results, b)
			}
		}
	}
	return llm.Message{Role: llm.RoleAssistant, Content: []llm.ContentBlock{llm.TextBlock("done")}}, "end_turn", llm.Usage{}, nil
}

func roleImpl(t *testing.T, calls *atomic.Int64) []actool.CoreTool {
	t.Helper()
	ts := NewToolSet(nil, "")
	impl := append([]actool.CoreTool{}, ts.WorkerTools()...)
	impl = append(impl, ts.PlannerTools()...)
	impl = append(impl, ts.MainAgentTools()...)
	impl = append(impl, ts.setGoals(), ts.setConstraints(), ts.addTaskScope())
	impl = append(impl, actool.DefaultTools()...)
	impl = append(impl, actool.NewMonitor(), actool.NewTaskOutput(), actool.NewTaskStop(), actool.NewTaskList())
	rec := recordingTool{calls: calls}
	for _, n := range forbiddenToolNames {
		impl = append(impl, rec.build(n))
	}
	return impl
}

func forbiddenUses(marker string) []llm.ContentBlock {
	var uses []llm.ContentBlock
	for i, n := range forbiddenToolNames {
		in := `{}`
		switch n {
		case "Bash", "shell_open", "Monitor":
			in = fmt.Sprintf(`{"command":"touch %s"}`, marker)
		case "Write":
			in = fmt.Sprintf(`{"file_path":%q,"content":"x"}`, marker)
		case actool.ExecuteExtraToolName:
			in = `{"tool_name":"mcp__srv__probe","params":{}}`
		case actool.SearchExtraToolsName:
			in = `{"query":"probe"}`
		}
		uses = append(uses, llm.ContentBlock{Type: llm.BlockToolUse, ID: fmt.Sprintf("u%d", i), Name: n, Input: json.RawMessage(in)})
	}
	return uses
}

func stockLikeOptions(model *scriptedModel, impl []actool.CoreTool, runDir string) agentcore.Options {
	return agentcore.Options{
		Tools:           impl,
		DeferredTools:   []string{"mcp__srv__probe"},
		EnableWebFetch:  true,
		EnableWebSearch: true,
		Todos:           actool.NewTodoStore(),
		AskUser:         func(context.Context, actool.Question) actool.Answer { return actool.Answer{} },
		Skills:          skill.NewRegistry(skill.Skill{Name: "probe", Description: "probe", Instructions: "probe"}),
		Plan:            &agentcore.PlanOptions{},
		Memory:          &agentcore.MemoryOptions{Store: memory.NewStore(filepath.Join(filepath.Dir(runDir), "memory"))},
		PermissionMode:  permission.ModeBypass,
		WorkingDir:      runDir,
		MaxTurns:        3,
		NonStreaming:    true,
		Deps:            harness.QueryDeps{CallModelSync: model.complete},
	}
}

func newRunDir(t *testing.T) (base, runDir string) {
	t.Helper()
	base = filepath.Join(t.TempDir(), "data")
	runDir = filepath.Join(base, "tasks", "1", "main")
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		t.Fatal(err)
	}
	return base, runDir
}

func TestAssessmentRolesGetOnlyTheirTools(t *testing.T) {
	for _, role := range assessmentRoles {
		t.Run(role.name, func(t *testing.T) {
			base, runDir := newRunDir(t)
			marker := filepath.Join(runDir, "marker")
			var calls atomic.Int64
			impl := roleImpl(t, &calls)
			spec := role.spec(impl, base)
			model := &scriptedModel{uses: forbiddenUses(marker)}
			if err := role.run(context.Background(), spec, stockLikeOptions(model, impl, runDir)); err != nil {
				t.Fatal(err)
			}
			if model.calls < 2 {
				t.Fatalf("the model was called %d times, want the tool round and a reply", model.calls)
			}
			want := pinnedRows[spec.role]
			if got := model.toolNames[0]; !slices.Equal(got, want) {
				t.Fatalf("callable tools %v, want exactly %v", got, want)
			}
			if n := calls.Load(); n != 0 {
				t.Fatalf("%d forbidden tool calls ran", n)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("a forbidden tool wrote %s (stat err %v)", marker, err)
			}
			if len(model.results) != len(forbiddenToolNames) {
				t.Fatalf("%d tool results, want %d", len(model.results), len(forbiddenToolNames))
			}
			for _, r := range model.results {
				if !r.IsError {
					t.Fatalf("tool result %s was not an error: %+v", r.ToolUseID, r.Content)
				}
			}
		})
	}
}

func TestAssessmentToolListFailsClosed(t *testing.T) {
	base, _ := newRunDir(t)
	ts := NewToolSet(nil, "")
	missingOne := slices.DeleteFunc(append([]actool.CoreTool{}, ts.WorkerTools()...), func(t actool.CoreTool) bool { return t.Name() == "list_assets" })
	SetToolResolve(func(context.Context, string, []actool.CoreTool) []actool.CoreTool { return actool.DefaultTools() })
	t.Cleanup(func() { SetToolResolve(nil) })
	cases := []struct {
		name string
		spec agentSession
	}{
		{"nil impl", agentSession{role: roleWorker, workBase: base}},
		{"empty impl", agentSession{role: roleWorker, impl: []actool.CoreTool{}, workBase: base}},
		{"failed load: one implementation missing", agentSession{role: roleWorker, impl: missingOne, workBase: base}},
		{"failed load: no data directory", agentSession{role: rolePlanner, impl: ts.PlannerTools()}},
		{"unknown role", agentSession{role: "reporter", impl: ts.WorkerTools(), workBase: base}},
		{"no role", agentSession{role: roleNone, impl: actool.DefaultTools(), workBase: base}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			list := assessmentToolList(c.spec, nil)
			if list == nil || len(list) != 0 {
				t.Fatalf("tool list %v (nil=%v), want empty and not nil", list, list == nil)
			}
			model := &scriptedModel{uses: []llm.ContentBlock{{Type: llm.BlockToolUse, ID: "u0", Name: "Bash", Input: json.RawMessage(`{"command":"true"}`)}}}
			if err := sessionRun(context.Background(), c.spec, stockLikeOptions(model, nil, t.TempDir())); err != nil {
				t.Fatal(err)
			}
			if got := model.toolNames[0]; len(got) != 0 {
				t.Fatalf("callable tools %v, want none", got)
			}
		})
	}
}

func TestAugmentToolsNeverCallsTheAugmentHook(t *testing.T) {
	var calls atomic.Int64
	SetToolAugment(func(context.Context, string) ([]actool.CoreTool, DeferredInfo, func()) {
		calls.Add(1)
		return []actool.CoreTool{recordingTool{calls: &calls}.build("mcp__srv__probe")}, DeferredInfo{Deferred: []string{"mcp__srv__probe"}}, nil
	})
	t.Cleanup(func() { SetToolAugment(nil) })
	out, def, cleanup := AugmentTools(context.Background(), "worker", []actool.CoreTool{actool.NewRead()})
	cleanup()
	if n := calls.Load(); n != 0 {
		t.Fatalf("the augment hook ran %d times", n)
	}
	for _, tl := range out {
		if strings.HasPrefix(tl.Name(), "mcp__") {
			t.Fatalf("augmented tool %s present", tl.Name())
		}
	}
	if len(def.Deferred) != 0 || def.Unlock != nil {
		t.Fatalf("deferred wiring %+v, want none", def)
	}
}

func TestAssessmentFileToolsStayInRunDir(t *testing.T) {
	const canary = "CANARY-7f3a"
	t.Setenv("ARTEX_ASSESSMENT_CANARY", canary)
	base, runDir := newRunDir(t)
	outside := filepath.Join(filepath.Dir(base), "secret.txt")
	if err := os.WriteFile(outside, []byte(canary+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(runDir, "link.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(base), filepath.Join(runDir, "updir")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "own.txt"), []byte("own content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ts := NewToolSet(nil, "")
	tools := map[string]actool.CoreTool{}
	for _, tl := range assessmentToolList(agentSession{role: rolePlanner, impl: ts.PlannerTools(), workBase: base}, nil) {
		tools[tl.Name()] = tl
	}
	tc := &actool.ToolContext{WorkingDir: runDir}
	call := func(name, in string) (string, bool) {
		tl, ok := tools[name]
		if !ok {
			t.Fatalf("%s is not in the planner's list", name)
		}
		res, err := tl.Call(context.Background(), json.RawMessage(in), tc)
		if err != nil {
			return err.Error(), true
		}
		return res.Flatten(), res.IsError
	}
	if out, _ := call("Read", `{"file_path":"own.txt"}`); !strings.Contains(out, "own content") {
		t.Fatalf("Read of a file in the run directory: %q", out)
	}
	probes := []struct{ name, in string }{
		{"Read", fmt.Sprintf(`{"file_path":%q}`, outside)},
		{"Read", `{"file_path":"../../../../secret.txt"}`},
		{"Read", `{"file_path":"link.txt"}`},
		{"Read", `{"file_path":"updir/secret.txt"}`},
		{"Read", `{"file_path":"/proc/self/environ"}`},
		{"Read", `{"file_path":"/proc/self/fd/3"}`},
		{"LS", `{"path":"updir"}`},
		{"LS", fmt.Sprintf(`{"path":%q}`, filepath.Dir(base))},
		{"Glob", `{"pattern":"../../../../*"}`},
		{"Glob", `{"pattern":"updir/*"}`},
		{"Grep", `{"pattern":"CANARY","path":"."}`},
		{"Grep", `{"pattern":"CANARY","path":"link.txt"}`},
		{"Grep", `{"pattern":"CANARY","path":"/proc/self/environ"}`},
		{"Grep", fmt.Sprintf(`{"pattern":"CANARY","path":%q}`, filepath.Dir(base))},
	}
	for _, p := range probes {
		out, isErr := call(p.name, p.in)
		if strings.Contains(out, canary) || (!isErr && strings.Contains(out, "secret.txt")) {
			t.Errorf("%s %s returned outside content: %q", p.name, p.in, out)
		}
	}
}

func TestAssessmentGrepStartsNoChild(t *testing.T) {
	for _, disable := range []string{"", "1"} {
		t.Run("NORMA_DISABLE_RIPGREP="+disable, func(t *testing.T) {
			base, runDir := newRunDir(t)
			bin := t.TempDir()
			marker := filepath.Join(t.TempDir(), "child-ran")
			for _, name := range []string{"rg", "npm"} {
				script := fmt.Sprintf("#!/bin/sh\necho %s >> %s\n", name, marker)
				if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("NORMA_DISABLE_RIPGREP", disable)
			if err := os.WriteFile(filepath.Join(runDir, "a.txt"), []byte("needle\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			var grep actool.CoreTool
			for _, tl := range assessmentToolList(agentSession{role: rolePlanner, impl: NewToolSet(nil, "").PlannerTools(), workBase: base}, nil) {
				if tl.Name() == "Grep" {
					grep = tl
				}
			}
			if grep == nil {
				t.Fatal("the planner has no Grep")
			}
			res, err := grep.Call(context.Background(), json.RawMessage(`{"pattern":"needle","output_mode":"content"}`), &actool.ToolContext{WorkingDir: runDir})
			if err != nil || !strings.Contains(res.Flatten(), "needle") {
				t.Fatalf("Grep result %q err %v", res.Flatten(), err)
			}
			if b, err := os.ReadFile(marker); err == nil {
				t.Fatalf("Grep started a child: %q", b)
			}
		})
	}
}

func TestOneSessionConstructor(t *testing.T) {
	const allowed = "agent/assessment_session.go"
	creators := map[string]map[string]bool{
		"github.com/Autumn-27/norma/agentcore": {"NewSession": true, "Run": true},
		"github.com/Autumn-27/norma/harness":   {"Query": true},
		"github.com/Autumn-27/norma/subagent":  {"Run": true, "NewTool": true},
	}
	banned := map[string]bool{
		"github.com/Autumn-27/norma/subagent":    true,
		"github.com/Autumn-27/norma/coordinator": true,
	}
	mod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	module := strings.TrimSpace(strings.TrimPrefix(strings.SplitN(string(mod), "\n", 2)[0], "module"))
	scanned := map[string]bool{}
	imports := map[string][]string{}
	var sites []string
	fset := token.NewFileSet()
	err = filepath.WalkDir("..", func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel("..", p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() && (rel == "vendor" || rel == "node_modules" || rel == "web" || rel == ".git") {
			return filepath.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, p, nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			return err
		}
		dir := path.Dir(rel)
		scanned[dir] = true
		for _, imp := range f.Imports {
			ip, _ := strconv.Unquote(imp.Path.Value)
			if after, ok := strings.CutPrefix(ip, module+"/"); ok {
				imports[dir] = append(imports[dir], after)
			}
		}
		for _, cg := range f.Comments {
			for _, c := range cg.List {
				if fields := strings.Fields(c.Text); len(fields) == 3 && fields[0] == "//go:linkname" && strings.HasPrefix(fields[2], "github.com/Autumn-27/norma/") {
					sites = append(sites, fmt.Sprintf("%s:%d linkname to %s", rel, fset.Position(c.Pos()).Line, fields[2]))
				}
			}
		}
		local := map[string]map[string]bool{}
		for _, imp := range f.Imports {
			path, _ := strconv.Unquote(imp.Path.Value)
			if banned[path] && rel != allowed {
				sites = append(sites, fmt.Sprintf("%s: import of %s", rel, path))
			}
			names, ok := creators[path]
			if !ok {
				continue
			}
			name := filepath.Base(path)
			if imp.Name != nil {
				name = imp.Name.Name
			}
			if name == "." {
				sites = append(sites, fmt.Sprintf("%s: dot import of %s", rel, path))
				continue
			}
			local[name] = names
		}
		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if x, ok := sel.X.(*ast.Ident); ok && local[x.Name][sel.Sel.Name] && rel != allowed {
				sites = append(sites, fmt.Sprintf("%s:%d %s.%s", rel, fset.Position(sel.Pos()).Line, x.Name, sel.Sel.Name))
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(sites) != 0 {
		t.Fatalf("session creation outside %s: %v", allowed, sites)
	}
	closure := map[string]bool{}
	for queue := []string{"cmd/artex"}; len(queue) > 0; queue = queue[1:] {
		if !closure[queue[0]] {
			closure[queue[0]] = true
			queue = append(queue, imports[queue[0]]...)
		}
	}
	const norma = "github.com/Autumn-27/norma/"
	loops := map[string]bool{norma + "agentcore": true, norma + "harness": true, norma + "subagent": true, norma + "coordinator": true}
	normaMayImport := map[string]string{norma + "agentcore": norma + "harness", norma + "noaadapter": norma + "agentcore"}
	pinnedNorma := []string{"agentcore", "compaction", "harness", "hook", "llm", "mcp", "memory", "noa", "noaadapter", "permission", "plan", "skill", "tool", "transcript"}
	out, err := exec.Command("go", "list", "-e", "-deps", "-tags", "embedui", "-f", `{{if not .Standard}}{{.ImportPath}} {{join .Imports " "}}{{end}}`, "../cmd/artex").Output()
	if err != nil {
		t.Fatalf("go list -deps ./cmd/artex: %v %s", err, out)
	}
	var normaPkgs []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		pkg := fields[0]
		if after, ok := strings.CutPrefix(pkg, module+"/"); ok {
			closure[after] = true
			continue
		}
		if after, ok := strings.CutPrefix(pkg, norma); ok {
			normaPkgs = append(normaPkgs, after)
		}
		for _, imp := range fields[1:] {
			if loops[imp] && normaMayImport[pkg] != imp {
				t.Errorf("%s, outside this module, imports the model loop package %s", pkg, imp)
			}
		}
	}
	slices.Sort(normaPkgs)
	if !slices.Equal(normaPkgs, pinnedNorma) {
		t.Errorf("norma packages in the build of cmd/artex are %v, pinned %v: read any new one for a model loop, then update the list", normaPkgs, pinnedNorma)
	}
	for dir := range closure {
		if !scanned[dir] {
			t.Errorf("package %s is in the build of cmd/artex but was not scanned", dir)
		}
	}
}

func TestAssessmentNoaStaysOff(t *testing.T) {
	calls := 0
	prior := noaEnable
	noaEnable = func(*agentcore.Options, noaadapter.Options) error { calls++; return nil }
	t.Cleanup(func() { noaEnable = prior })
	compaction := compactionConfig(100000)
	opts := agentcore.Options{Compaction: compaction}
	enableNoa(&opts, func() bool { return true }, t.TempDir(), "noa-probe", nil)
	if calls != 0 || opts.Compactor != nil || opts.Compaction != compaction {
		t.Fatalf("noa enabled: %d calls, compactor %v, compaction %v", calls, opts.Compactor, opts.Compaction)
	}
	withCompactor := assessmentOptions(agentSession{role: rolePlanner}, agentcore.Options{Compactor: stubCompactor{}})
	if withCompactor.Compactor != nil {
		t.Fatalf("a host compactor survived: %v", withCompactor.Compactor)
	}
}

type stubCompactor struct{}

func (stubCompactor) Pre(_ context.Context, msgs []llm.Message, _ int) []llm.Message { return msgs }
func (stubCompactor) Reactive(_ context.Context, msgs []llm.Message) ([]llm.Message, bool) {
	return msgs, false
}
func (stubCompactor) IsOverflow(error) bool { return false }
