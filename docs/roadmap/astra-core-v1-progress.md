# Astra Core V1 — Delivery Timeline and Progress

**Last updated:** 2027-01-02 (Asia/Jakarta)  
**Planning baseline:** V1 scope and release checklist merged as PR #11.  
**Current main:** `2ab2e9645c2bf6ab1c32f08afcdc810b088117d663f0f51b083e73733194e789` (PR #13 / 2D.17 merge).

## V1 finish line

V1 is a local-first, single-operator backend agent runtime with one host-selected
agent profile, one configured OpenAI-compatible provider route, authenticated
REST/SSE conversations, durable SQLite memory and recovery, explicitly
allowlisted read-only native tools, and tested backup/restore plus deployment
runbooks.

Multi-user/RBAC, multi-agent delegation, plugin/MCP marketplace, dashboard,
mobile client, and model-directed side-effecting tools remain post-V1 scope.

## Progress at a glance

**Final V1 delivery milestones:** 2 of 4 complete (**50% of this milestone
track**). This is a count of the four release milestones defined in the V1
plan, not a claim that only 25% of Astra Core's total code or functionality is
complete. The broader Agent Engine, provider, memory, conversation, governance,
and tool foundations were implemented in earlier milestones.

~~~text
V1 final-mile milestones
[██████████░░░░░] 2 / 4 complete
~~~

| Milestone | Planned focus | Status | Evidence |
|---|---|---|---|
| 2D.16 | API Tool Runtime Integration | **Complete** | PR #12 merged; post-merge CI #53299262755 green |
| 2D.17 | Operator Surface and Readiness | **Complete** | PR #13 merged; post-merge CI #53307932677 green on Ubuntu and Windows; GitGuardian and Greptile Security passed |
| 2D.18 | Data Operations and Deployment Runbook | **In progress** | Branch `feat/2d18-data-operations-deployment-runbook`; backup/verify/restore CLI and deployment runbook under implementation |
| 2D.19 | V1 End-to-End Acceptance and Release Hardening | Planned | Not started |

## Timeline

The original planning range for 2D.16–2D.19 was **2–4 weeks of part-time
implementation**, with medium-low confidence until tool runtime integration
was proven. 2D.16 and 2D.17 are now merged, so the remaining work is 2D.18–2D.19.
The ranges below are planning windows from the January 2, 2027 baseline, not
delivery promises.

| Window | Milestone | Intended outcome |
|---|---|---|
| Week 1 | 2D.16 — complete | Real API conversations can call an explicitly allowlisted private-memory tool with durable audit/checkpoints. |
| Week 1–2 | 2D.17 — complete | Operator can check readiness, inspect sessions/turns, and search private memory through bounded authenticated APIs. |
| Week 2–3 | 2D.18 — current | SQLite backup/restore, integrity checks, schema-upgrade procedure, deployment and Windows operating runbook. |
| Week 3–4 | 2D.19 — final | Process-level end-to-end acceptance, recovery/backup drills, resource tests, final security review, V1 tag/release notes. |

Re-estimate after 2D.18 is merged. If backup/restore or process-level recovery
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

2D.17 evidence: PR #13 merged at `2ab2e964`; post-merge CI run #53307932677 passed Ubuntu/Windows formatting, workspace tests, and Clippy. GitGuardian and Greptile Security both passed before merge.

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
| 2027-01-02 | 2D.17 — Operator Surface and Readiness | PR #13 |

**Current blocker:** no known blocker on `main`. 2D.18 remains in progress until its backup/restore tests, cross-platform CI, security checks, merge, and post-merge CI all pass.
