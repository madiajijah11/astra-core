# Astra Core V1 — Delivery Timeline and Progress

**Last updated:** 2027-01-02 (Asia/Jakarta)  
**Planning baseline:** V1 scope and release checklist merged as PR #11.  
**Current main:** `a3b33665118b4f0df415175ad378e12f8976307ca8982131dcaeffcce272848a`

## V1 finish line

V1 is a local-first, single-operator backend agent runtime with one host-selected
agent profile, one configured OpenAI-compatible provider route, authenticated
REST/SSE conversations, durable SQLite memory and recovery, explicitly
allowlisted read-only native tools, and tested backup/restore plus deployment
runbooks.

Multi-user/RBAC, multi-agent delegation, plugin/MCP marketplace, dashboard,
mobile client, and model-directed side-effecting tools remain post-V1 scope.

## Progress at a glance

**Final V1 delivery milestones:** 1 of 4 complete (**25% of this milestone
track**). This is a count of the four release milestones defined in the V1
plan, not a claim that only 25% of Astra Core's total code or functionality is
complete. The broader Agent Engine, provider, memory, conversation, governance,
and tool foundations were implemented in earlier milestones.

```text
V1 final-mile milestones
[█████░░░░░░░░░░░] 1 / 4 complete
```

| Milestone | Planned focus | Status | Evidence |
|---|---|---|---|
| 2D.16 | API Tool Runtime Integration | **Complete** | PR #12 merged; post-merge CI #53299262755 green |
| 2D.17 | Operator Surface and Readiness | **In progress — implementation/CI green** | PR #13 open; Ubuntu + Windows format/tests/Clippy passed in run #53306078460; GitGuardian passed; Greptile P1 fixed and thread resolved; security re-review pending |
| 2D.18 | Data Operations and Deployment Runbook | Planned | Not started |
| 2D.19 | V1 End-to-End Acceptance and Release Hardening | Planned | Not started |

## Timeline

The original planning range for 2D.16–2D.19 was **2–4 weeks of part-time
implementation**, with medium-low confidence until tool runtime integration
was proven. 2D.16 is now merged, so the remaining work is 2D.17–2D.19.
The ranges below are planning windows from the January 2, 2027 baseline, not
delivery promises.

| Window | Milestone | Intended outcome |
|---|---|---|
| Week 1 | 2D.16 — complete | Real API conversations can call an explicitly allowlisted private-memory tool with durable audit/checkpoints. |
| Week 1–2 | 2D.17 — current | Operator can check readiness, inspect sessions/turns, and search private memory through bounded authenticated APIs. |
| Week 2–3 | 2D.18 — next | SQLite backup/restore, integrity checks, schema-upgrade procedure, deployment and Windows operating runbook. |
| Week 3–4 | 2D.19 — final | Process-level end-to-end acceptance, recovery/backup drills, resource tests, final security review, V1 tag/release notes. |

Re-estimate after 2D.17 is merged. If backup/restore or process-level recovery
reveals storage redesign work, update the timeline rather than silently
expanding a milestone.

## Merge and completion rules

A milestone is counted complete only when:

1. Its independent PR is created directly from the latest `main`.
2. Ubuntu and Windows formatting, full workspace tests, and Clippy all pass.
3. GitGuardian and Greptile Security pass, with no unresolved blocking review
   findings or review threads.
4. The PR is merged to `main`.
5. The post-merge Ubuntu/Windows workflow passes on the merge commit.

Current 2D.17 evidence snapshot: branch head `d0c4d91b6b36ea737a4080ec758e16d8e0e149c12f4143be685c0557e1a84bf4`; CI run #53306078460 passed Ubuntu/Windows format, workspace tests, and Clippy; GitGuardian scanned eight commits without secrets. The prior Greptile P1 finding was fixed by applying agent filtering before SQL ordering/limit/cursor construction and adding a regression test; the review thread is resolved, with refreshed security review still pending.

Work on an open branch is shown as **in progress**, never complete. All
milestones update this document and
`docs/specification/astra-core-v1-scope-and-release-checklist.md`.

## Recent completed milestones

| Date | Milestone | Merge |
|---|---|---|
| 2027-01-02 | 2D.14 — Authenticated Conversation HTTP API | PR #9 |
| 2027-01-02 | 2D.15 — Conversation SSE Streaming | PR #10 |
| 2027-01-02 | V1 scope and release checklist | PR #11 |
| 2027-01-02 | 2D.16 — API Tool Runtime Integration | PR #12 |

**Current blocker:** no code or CI blocker is known on the 2D.17 branch. PR #13 remains open while security re-review is refreshed after fixing the P1 cross-agent recoverable-turn cursor finding. Its review thread is resolved. 2D.17 remains in progress until security review passes, PR #13 is merged, and post-merge CI passes.
