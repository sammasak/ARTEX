# Patches on the homelab branch

1. `main` mirrors upstream BaaRai/ARTEX and never carries a commit of ours.
2. `homelab` holds our patches on top of an upstream point; nixos-config pins it by rev.
3. Upstream is taken in by merging an upstream tag or commit into `homelab`, never by rebase or force-push.
4. Each patch is one single-purpose commit, arriving by its own PR, with its row below.
5. Whether a patch is offered upstream is the owner's call; none is offered by default.

| Patch | Purpose | Files touched | Tests | Offered upstream |
|---|---|---|---|---|
| 1. tool allowlist | Every agent session is built by one constructor that gives its role a fixed, named tool list and nothing else, never nil; skill and MCP augmentation, deferred tools, web fetch and search, background tasks and noa are off. | New: `agent/assessment_session.go`, `agent/assessment_session_test.go`, `agent/assessment_sites_test.go`. Upstream, one-line call-site swaps: `agent/assembly.go`, `agent/capture.go`, `agent/chat.go`, `agent/goals.go`, `agent/mainagent.go`, `agent/noa.go`, `agent/planner.go`, `agent/provider.go`, `agent/worker.go`. Upstream tests flipped to the new behaviour: `agent/hooks_reach_test.go`, `agent/webfetch_dialer_test.go`, `agent/webfetch_redirect_test.go`. Upstream tests skipped, one line each: `agent/noa_budget_test.go` (3), `agent/review_context_test.go`, `agent/side_questions_test.go`. | `TestAssessmentRolesGetOnlyTheirTools`, `TestAssessmentSitesOfferTheirRows`, `TestAssessmentToolListFailsClosed`, `TestAugmentToolsNeverCallsTheAugmentHook`, `TestAssessmentFileToolsStayInRunDir`, `TestAssessmentGrepStartsNoChild`, `TestOneSessionConstructor`, `TestAssessmentNoaStaysOff` (package `agent`) | owner's call, not offered |
