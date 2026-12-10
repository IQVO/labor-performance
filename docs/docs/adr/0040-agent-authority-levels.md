---
id: 0040-agent-authority-levels
slug: /adr/0040-agent-authority-levels
title: "40. Agent authority levels on every MCP tool and A2A skill (AS-1)"
sidebar_label: "40. Agent authority levels (AS-1)"
description: "ADR 0040 — every MCP tool declares its Agentic Standard v2 authority level in tools/list _meta com.warehouse/authority and every A2A skill carries an authority:L<n> tag. All four MCP tools and both A2A skills are L1; no L2, no L3, no L4. Pinned by the tool registry golden's authority column and a fitness test per adapter."
---

# 40. Agent authority levels on every MCP tool and A2A skill (AS-1)

## Status

Accepted (2026-12-06). Adopts the fleet rule `agent-authority` (Agentic Standard v2, AS-1) for this context. It
changes no tool, skill, argument, annotation or use case: it adds a declaration to the surfaces
[ADR 0009](./0009-mcp-inbound-adapter.md), [ADR 0014](./0014-labor-utilization-idleness.md),
[ADR 0030](./0030-mcp-eval-and-governance-gates.md) and [ADR 0036](./0036-a2a-inbound-adapter.md) already define.

## Context

The fleet capability graph (warehouse-docs `docs/architecture/agent-capability-graph.json`) resolves an agent intent
against every context's tools and skills and derives the confirmation a caller must apply from each route's authority
level. Every route of this context was listed as `unclassified`: four MCP tools (`get_associate_scorecard`,
`get_labor_standard`, `get_task_type_performance`, `get_task_type_utilization`) and two A2A skills
(`associate_scorecard`, `task_type_status`) declared no level.

The levels (fleet rule): **L1** inform, reads facts and changes nothing; **L2** recommend, returns a proposal or a
ranking and changes nothing (read-only, raises no event); **L3** act on approval, changes state, a human confirmation
sits between the proposal and the call; **L4** acts within an envelope, only where an ADR of the owning context grants
it. The level documents the gating the CALLER applies: these surfaces are unauthenticated
([ADR 0012](./0012-remove-rest-auth-layer.md)), so the level is a declaration, not access control.

This context's agent surfaces are read-only by charter: `DefineStandard` stays on REST (an operator decision) and
`RecordTaskPerformance` is driven only by fulfillment-execution's `TaskCompleted` event. labor-performance makes no
REST or MCP call to a sibling context, so there is no outbound route to classify.

## Decision

1. **MCP.** Every `mcp.Tool` registers `Meta: authorityL1Meta()` (one helper per level in use), i.e. `_meta["com.warehouse/authority"]` on
   `tools/list` (`internal/adapters/inbound/mcp/authority.go`).
2. **A2A.** Every Agent Card skill carries exactly one `authority:L<n>` tag beside its existing `read` tag.
3. **Levels.**

   | Surface | Tool / skill | ReadOnlyHint / tag | Level | Why |
   | --- | --- | --- | --- | --- |
   | MCP | `get_associate_scorecard` | true | L1 | Returns one associate's scorecard (`GetAssociateScorecard`): counts, means, trend and the coaching flag, all facts derived deterministically from recorded tasks. |
   | MCP | `get_labor_standard` | true | L1 | Returns the active engineered standard (`GetStandard`): a fact. |
   | MCP | `get_task_type_performance` | true | L1 | Returns the fleet-wide read model of one task type (`GetTaskTypePerformance`): a fact. |
   | MCP | `get_task_type_utilization` | true | L1 | Returns measured task and idle time over a window (`GetUtilization.ForTaskType`): a fact. |
   | A2A | `associate_scorecard` | read | L1 | Same use case and output as the MCP scorecard tool. |
   | A2A | `task_type_status` | read | L1 | Composes the three task-type reads (performance, active standard, utilization); no ranking, no proposal. |

   **Why the scorecard is L1, not L2.** The `coachingFlag` is the closest thing to a recommendation on this surface,
   so it was weighed against L2. It is a deterministic threshold fact ("the 3 most recent scored tasks were all below
   the coaching floor", [ADR 0005](./0005-associate-trend-and-coaching-flag.md)), not a proposal, ranking or suggested
   action; ADR 0005 and both tool descriptions already state it is a visibility signal for a human and never a trigger
   to act. `trend` is likewise a classification of recorded facts. No tool or skill proposes, ranks or suggests a next
   action, so none is L2. There is no write, so nothing is L3, and no ADR grants L4.
4. **No surface change.** Every MCP tool already declared `ReadOnlyHint: true`, so no hint changed; both skills keep
   their `read` tag and descriptions.
5. **Pinned.** `testdata/tool_registry.golden` gains a fourth column, `authority` (TSV: name, readOnly, destructive,
   authority). `TestEveryAgentToolDeclaresAuthority` runs in both adapter packages: the MCP half lists the whole
   registry over the real Streamable HTTP handler and asserts exactly one valid level per tool, ReadOnlyHint false ⇒
   L3, read-only ⇒ L1 or L2, and the level of the table above (an unknown tool fails too); the A2A half asserts the
   same on the Agent Card (`write` tag ⇒ L3, otherwise L1/L2). Each half has a table test proving the sensor fails on
   a missing, duplicated, unknown, L4 or mismatched level. Deleting one declaration turns the fitness test (and, on
   MCP, the golden) red.

## Consequences

- The fleet catalogue can classify this context's six routes instead of listing them `unclassified`: every one
  becomes confirmation `none`.
- A new tool or skill cannot ship untagged: the fitness tests reject an undeclared or unlisted one, and the golden
  makes every level change a reviewed diff.
- A future write tool or skill needs its own ADR amending the read-only charter (ADR 0009, ADR 0036) and lands as L3;
  a future recommendation (for example a ranked coaching list) lands as L2 and must stay read-only.
- Not done here: agent attribution (`initiated_by`, AS-3) has nothing to stamp without a write; the stateless MCP
  handler, resources and prompts are unchanged. The released bundle `system/2.0.4/` is a snapshot of that release and
  is not edited; the next release bundle carries the tags.
