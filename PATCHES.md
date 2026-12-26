# Patches on homelab

- `main` mirrors upstream BaaRai/ARTEX and never carries a commit of ours.
- `homelab` holds our patches on top of an upstream point.
- Upstream is taken into `homelab` by merge, never by rebase or force-push.
- Each patch is one single-purpose commit, arriving on `homelab` by a PR on this fork.
- Offering a patch upstream is the owner's call.

| Patch | Purpose | Files | Checks | Offered upstream |
|---|---|---|---|---|
| nix-flake | Nix flake (package, UI, checks, dev shell) and a devenv on the devenv-platform `go` preset, so nixos-config builds the package from this branch | new: `flake.nix`, `flake.lock`, `nix/`, `devenv.nix`, `devenv.yaml`, `devenv.lock`, `PATCHES.md`; edited: `.gitignore` (ignore `.devenv/` and `/result`) | `nix flake check -L` (package with the gate tests in `nix/gate-tests.nix` PASS, no SKIP; gofmt; go vet; web typecheck and script tests; shellcheck); `devenv test` | owner's call, not offered |
| tool-allowlist | Every agent session is built by one constructor that gives its role a fixed, named tool list and nothing else, never nil; skill and MCP augmentation, deferred tools, web fetch and search, background tasks and noa are off; any name it cannot build leaves the session with no tools | new: `agent/assessment_session.go`, `agent/assessment_session_test.go`, `agent/assessment_sites_test.go`; edited: upstream files below; `nix/gate-tests.nix` (8 names), `nix/package.nix` (the gate tests also run in `./agent`) | the gate tests in `nix/gate-tests.nix` for `./agent`, run by the package build and `devenv test` | owner's call, not offered |

## tool-allowlist

Roles and their lists, in `agent/assessment_session.go`: worker 10 tools, planner 18, goals 2; main, chat, triggered agents and the connection test get none.

The patch picks each session's tools from its row before upstream's per-agent tools table and `findingWorkflowTools` apply, so those operator settings have no effect on the sessions it builds.

Upstream files touched (lines added/removed):
- Call sites, one line each: `agent/assembly.go` +1/-1 (`ToolAugment()` to `assessmentToolAugment()`), `agent/noa.go` +1/-1 (`assessmentNoaAllowed`), `agent/capture.go`, `agent/chat.go`, `agent/goals.go`, `agent/mainagent.go`, `agent/planner.go`, `agent/provider.go`, `agent/worker.go` +1/-1 each (`agentcore.NewSession`, `agentcore.Run` or `captureRun` to `newAgentSession`, `runAgentSession` or `captureRunAs`).
- Upstream tests flipped to the new behaviour: `agent/hooks_reach_test.go` +19/-9, `agent/webfetch_dialer_test.go` +6/-13, `agent/webfetch_redirect_test.go` +4/-7, `server/target_gate_scope_test.go` +9/-5.
- Upstream tests skipped, one `t.Skip` line each: `agent/noa_budget_test.go` +3, `agent/review_context_test.go` +1, `agent/side_questions_test.go` +1, and in `server` (the 12 below, less the rewritten one) `assembly_test.go` +1, `customtool_dial_test.go` +1, `customtool_target_gate_test.go` +4, `finding_retests_test.go` +2, `finding_workflow_test.go` +1, `target_gate_flag_test.go` +1, `target_redirect_test.go` +1.

Guarded by the gate tests: `TestAssessmentRolesGetOnlyTheirTools`, `TestAssessmentSitesOfferTheirRows`, `TestAssessmentToolListFailsClosed`, `TestAugmentToolsNeverCallsTheAugmentHook`, `TestAssessmentFileToolsStayInRunDir`, `TestAssessmentGrepStartsNoChild`, `TestOneSessionConstructor`, `TestAssessmentNoaStaysOff`. `TestOneSessionConstructor` also fails on any import of `norma/subagent` or `norma/coordinator` outside `agent/assessment_session.go`, since both run their own model loop over a caller's registry; the role rows are pinned as literals in the tests.

Expected conflict points at an upstream sync, measured by local merges from `ab40834`:
- v0.7.0: none.
- v0.7.1: `agent/goals.go`, `agent/planner.go`, `agent/provider.go` (our call-site lines), `agent/hooks_reach_test.go`, `agent/webfetch_dialer_test.go` (our flipped assertions).
- v0.7.2: `agent/capture.go`, `agent/chat.go`, `agent/goals.go`, `agent/mainagent.go`, `agent/worker.go`. Upstream moves every site to its own `newSession` in `agent/session.go`, and `TestOneSessionConstructor` fails on it by design: route `newAgentSession` through it or replace its body. `DecomposeGoalsWithProvider` gains an argument used by `assessment_sites_test.go`.
- upstream main after v0.7.2: none beyond the above.
- Upstream tests added after `ab40834` that expect the stock tools fail and must be skipped or flipped at each step: 2 at v0.7.0, 5 at v0.7.1, 6 at v0.7.2, 9 at main.

### Pre-existing failing `server` tests (not gate tests)

These 12 failed on the patched tree before this section. (a) asserts a stock tool the patch removes on purpose; (b) covers target-gate or scope behaviour that still matters.

| Test | Group | What happens |
|---|---|---|
| `TestAssembleVisibleSkill` | a | skipped: skill augmentation is off |
| `TestBypass_CustomScriptToolTargetNotGated` | a | skipped: custom script tools are on no list |
| `TestRetestHTTPThroughConversationAndTools` | a | skipped: retest tools are on no list |
| `TestRetestFixedUpdatesFindingThroughConversation` | a | skipped: retest tools are on no list |
| `TestFindingWorkflowReporterBindsBeforeWritingReport` | a | skipped: tool augmentation is off |
| `TestSpawnTaskSeesCallerScopeThroughHarness` | a | skipped: spawn_task is on no list; the hand-built caller-context test above it still runs |
| `TestEveryAgentKindCarriesTargetScope` | b | rewritten: the main-agent turn now requires that no tool call happens, and every site, the main agent's included, still checks the scope, wait bound, gate flag and interceptor |
| `TestTargetGateEndToEnd` | b | skipped: no role sends a request; the fetch patch's tests must cover it |
| `TestTargetGateEndToEndDialRebindBlocked` | b | skipped: as above, the fetch patch |
| `TestRedirectRequestSurvivesAndRetryPasses` | b | skipped: as above, the fetch patch |
| `TestGateOffTaskIsUnchanged` | b | skipped: as above, the fetch patch |
| `TestDenyRuleWinsBeforeRenderedTarget` | b | skipped: no worker tool sends a request; the fetch patch must show a deny rule wins before any target is read |
