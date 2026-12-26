# Patches on homelab

- `main` mirrors upstream BaaRai/ARTEX and never carries a commit of ours.
- `homelab` holds our patches on top of an upstream point.
- Upstream is taken into `homelab` by merge, never by rebase or force-push.
- Each patch is one single-purpose commit, arriving on `homelab` by a PR on this fork.
- Offering a patch upstream is the owner's call.

| Patch | Purpose | Files | Checks | Offered upstream |
|---|---|---|---|---|
| nix-flake | Nix flake (package, UI, checks, dev shell) and a devenv on the devenv-platform `go` preset, so nixos-config builds the package from this branch | new: `flake.nix`, `flake.lock`, `nix/`, `devenv.nix`, `devenv.yaml`, `devenv.lock`, `PATCHES.md`; edited: `.gitignore` (ignore `.devenv/` and `/result`) | `nix flake check -L` (package with the gate tests in `nix/gate-tests.nix` PASS, no SKIP; gofmt; go vet; web typecheck and script tests; shellcheck); `devenv test` | owner's call, not offered |
| metrics | Prometheus metrics, counts only, on a listener of its own that starts only when `ARTEX_METRICS_ADDR` is set: `GET /metrics` alone, every label value a closed set in `homelabmetrics/metrics.go` with `other` for anything outside it; tasks and findings read from PostgreSQL at scrape time (2 s timeout, 5 s cache); model calls and tokens read from the `llm_usage` ledger incrementally by id (chunked, rows younger than 30 s left for the next read, `artex_metrics_ledger_caught_up` 0 until the first read after start has caught up); task runs counted by hooks for runs this process saw start, at most 1024 open runs tracked (oldest dropped); every `_total` series counts since process start, so a restart is a counter reset and ledger deletes never lower it; the hooks keep no state unless the listener is on; no new dependency | new: `homelabmetrics/` (exposition.go, metrics.go and three test files), `server/homelab_metrics.go`; upstream, added lines only: `cmd/artex/main.go` +1 (`server.StartHomelabMetrics(ctx, mgr)` before `// Wait for a stop signal.`), `server/goals.go` +1 (`metricsRunStarted(t.ID)` first in `startAdmittedTask`), `server/manager.go` +2 (`metricsRunEnded(id, status)` in `SetTaskStatusGuarded` and `SetTaskStatus`); patch 0: `nix/gate-tests.nix` +10 names, `nix/package.nix` check phase also tests `./homelabmetrics`. Conflict points at an upstream sync: those four lines and the signatures they sit in (`startAdmittedTask`, `SetTaskStatusGuarded`, `SetTaskStatus`, `run()`'s `ctx`/`mgr`), `Manager.PG()`, and the `tasks`, `findings` and `llm_usage` columns and status sets the scrape reads, including `llm_usage.id` as a BIGSERIAL primary key and `ts` | gate tests in `homelabmetrics`: `TestExpositionFormat`, `TestClosedSetsKeepTextOut`, `TestTaskRunCountedOncePerRun`, `TestListenerAbsentWhenUnset`, `TestListenerServesOnlyGetMetrics`, `TestScrapeWithDatabaseDown`, `TestHooksKeepNoStateWhenOff`, `TestOpenRunsBounded`, `TestDatabaseCountsUseClosedSets` and `TestLedgerReadIsIncremental` (sandbox PostgreSQL), all PASS with no SKIP in the package build | owner's call, not offered |
| tool-allowlist | Every agent session is built by one constructor that gives its role a fixed, named tool list and nothing else, never nil; skill and MCP augmentation, deferred tools, web fetch and search, background tasks and noa are off; any name it cannot build leaves the session with no tools | new: `agent/assessment_session.go`, `agent/assessment_session_test.go`, `agent/assessment_sites_test.go`; edited: upstream files below; `nix/gate-tests.nix` (8 names), `nix/package.nix` (the gate tests also run in `./agent`) | the gate tests in `nix/gate-tests.nix` for `./agent`, run by the package build and `devenv test` | owner's call, not offered |
| edge-identity | Opt-in sign-in by the identity a reverse proxy in front has already authenticated. On only when `ARTEX_EDGE_USER_HEADER`, `ARTEX_EDGE_PEERS` and `ARTEX_EDGE_USERS` are all set; otherwise nothing in it runs. A `GET /api/auth/status` whose TCP peer (`RemoteAddr`, never a header) is in the peer list and whose header carries exactly one listed username gets `initialized: true` and the same session token a password login issues; the login page stores it and opens the UI. A listed peer with an unlisted, empty or repeated value gets 403; any other peer, and a listed peer without the header, get the stock answer. While on, no setup token is made or logged, so `POST /api/auth/init` is always 403 | new: `server/edge_identity.go`, `server/edge_identity_test.go`; upstream, lines added or changed: `cmd/artex/main.go` +5/-1 (read the settings after `ARTEX_TRUSTED_PROXIES`, pass `WithEdgeIdentity`), `server/auth.go` +7 (first in `authStatus` and in `initSetupToken`), `server/server.go` +1 (the `edgeID` field), `web/src/lib/api.ts` +1/-1 (the optional `token` in `authStatus`), `web/src/app/(auth)/login/page.tsx` +7/-1 (store that token and go to the UI); patch 0: `nix/gate-tests.nix` +10 names, `nix/package.nix` check phase also tests `./server` | gate tests in `server`: `TestEdgeIdentitySignsInAllowedUserFromAllowedPeer`, `TestEdgeIdentityIgnoresHeaderFromOtherPeer`, `TestEdgeIdentityRefusesUnlistedUser`, `TestEdgeIdentityWithoutHeaderIsStock`, `TestEdgeIdentityOffIgnoresHeader`, `TestEdgeIdentityIgnoresForwardedFor`, `TestEdgeIdentityIssuesNoSetupToken`, `TestEdgeIdentityLeavesLoginLimiterAlone`, `TestEdgeIdentityLogsNoIdentity`, `TestEdgeIdentitySettings` (sandbox PostgreSQL), all PASS with no SKIP in the package build | owner's call, not offered |

## tool-allowlist

Roles and their lists, in `agent/assessment_session.go`: worker 10 tools, planner 18, goals 2; main, chat, triggered agents and the connection test get none.

The patch picks each session's tools from its row before upstream's per-agent tools table and `findingWorkflowTools` apply, so those operator settings have no effect on the sessions it builds.

Upstream files touched (lines added/removed):
- Call sites, one line each: `agent/assembly.go` +1/-1 (`ToolAugment()` to `assessmentToolAugment()`), `agent/noa.go` +1/-1 (`assessmentNoaAllowed`), `agent/capture.go`, `agent/chat.go`, `agent/goals.go`, `agent/mainagent.go`, `agent/planner.go`, `agent/provider.go`, `agent/worker.go` +1/-1 each (`agentcore.NewSession`, `agentcore.Run` or `captureRun` to `newAgentSession`, `runAgentSession` or `captureRunAs`).
- Upstream tests flipped to the new behaviour: `agent/hooks_reach_test.go` +19/-9, `agent/webfetch_dialer_test.go` +6/-13, `agent/webfetch_redirect_test.go` +4/-7, `server/target_gate_scope_test.go` +9/-5.
- Upstream tests skipped, one `t.Skip` line each: `agent/noa_budget_test.go` +3, `agent/review_context_test.go` +1, `agent/side_questions_test.go` +1, and in `server` (the 12 below, less the rewritten one) `assembly_test.go` +1, `customtool_dial_test.go` +1, `customtool_target_gate_test.go` +4, `finding_retests_test.go` +2, `finding_workflow_test.go` +1, `target_gate_flag_test.go` +1, `target_redirect_test.go` +1.

Guarded by the gate tests: `TestAssessmentRolesGetOnlyTheirTools`, `TestAssessmentSitesOfferTheirRows`, `TestAssessmentToolListFailsClosed`, `TestAugmentToolsNeverCallsTheAugmentHook`, `TestAssessmentFileToolsStayInRunDir`, `TestAssessmentGrepStartsNoChild`, `TestOneSessionConstructor`, `TestAssessmentNoaStaysOff`. `TestOneSessionConstructor` also fails on any import of `norma/subagent` or `norma/coordinator` outside `agent/assessment_session.go`, since both run their own model loop over a caller's registry; it also fails on any `//go:linkname` to a `github.com/Autumn-27/norma/` symbol, skips only the top-level `vendor`, `node_modules`, `web` and `.git`, and fails if any in-module package in the build of `./cmd/artex` (`go list -e -deps` and the import graph) was not scanned; any package from another module in that build that imports `norma/agentcore`, `harness`, `subagent` or `coordinator` fails it too, except norma's own `agentcore` (imports `harness`) and `noaadapter` (imports `agentcore`, for its options type); assembly (`.s`) files are not scanned; the role rows are pinned as literals in the tests.

Expected conflict points at an upstream sync, measured by local merges from `ab40834`:
- v0.7.0: none.
- v0.7.1: `agent/goals.go`, `agent/planner.go`, `agent/provider.go` (our call-site lines), `agent/hooks_reach_test.go`, `agent/webfetch_dialer_test.go` (our flipped assertions).
- v0.7.2: `agent/capture.go`, `agent/chat.go`, `agent/goals.go`, `agent/mainagent.go`, `agent/worker.go`. Upstream moves every site to its own `newSession` in `agent/session.go`, and `TestOneSessionConstructor` fails on it by design: route `newAgentSession` through it or replace its body. `DecomposeGoalsWithProvider` gains an argument used by `assessment_sites_test.go`.
- upstream main after v0.7.2: none beyond the above.
- Every Norma bump: `TestOneSessionConstructor` pins the 14 norma packages in the `cmd/artex` build as a literal list and fails until someone reads any new package for a model loop and updates the list.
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

## edge-identity

The settings, all three required:

- `ARTEX_EDGE_USER_HEADER`: the header the proxy sets, e.g. `X-Authentik-Username`. Letters, digits and `-`; empty is a start error.
- `ARTEX_EDGE_PEERS`: comma-separated addresses or CIDRs, the grammar of `ARTEX_TRUSTED_PROXIES`. Only these direct TCP peers may assert the header. Empty or malformed is a start error.
- `ARTEX_EDGE_USERS`: comma-separated usernames, compared exactly. Empty refuses everyone.

One or two of them set leaves the feature off and logs one line naming the three variables, never a value.

What it does not change: there is still one account, `ARTEX`, and the token is the stock 7-day token at the stored password version, so password change, session checks and `approver` behave as before. Neither `X-Forwarded-For` nor `ARTEX_TRUSTED_PROXIES` is read on this path. It never calls the login limiter, so it cannot use up the password login's budget. It writes no username, header value or token to a log line, and it adds no metric. The response carries `Cache-Control: no-store`.

Conflict points at an upstream sync: the first lines of `authStatus` and `initSetupToken` in `server/auth.go`, the `Server` struct beside `trustedProxies`, the `ARTEX_TRUSTED_PROXIES` block and the `server.New` call in `cmd/artex/main.go`, and the `authStatus` effect in `web/src/app/(auth)/login/page.tsx`.
