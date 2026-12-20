# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzSkillRequestText` | `internal/adapters/inbound/a2a` | FuzzSkillRequestText: ANY text in the first message part never panics the skill dispatcher, and the answer is always exactly one of a result or a problem (never both, never neither). With a seeded read-only stack the only problems |
| `FuzzTaskTypeStatusArgs` | `internal/adapters/inbound/a2a` | FuzzTaskTypeStatusArgs: arguments that decode strictly either answer or are refused with a 400/404, never a 500. A windowSeconds that fits a time.Duration is echoed back as the utilization window (0 means the 1h default), a negati |
| `FuzzAssociateScorecardArgs` | `internal/adapters/inbound/a2a` | FuzzAssociateScorecardArgs: any arguments document never panics; an accepted one names a non-blank associate and the scorecard answers for exactly that associate, with a null mean only when nothing was scorable. |
| `FuzzToolArgsTaskType` | `internal/adapters/inbound/mcp` | FuzzToolArgsTaskType: the task-type taking tools never panic for any argument. A task type that is not exactly PICK, PACK or SLAM is refused (never a result), a known one is answered with that type echoed back, and nullable figure |
| `FuzzToolArgsAssociateScorecard` | `internal/adapters/inbound/mcp` | FuzzToolArgsAssociateScorecard: any associate id never panics; an empty id or one never recorded is refused, a recorded one is answered for exactly that associate. |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDefineStandardBody` | `internal/adapters/inbound/http` | FuzzDefineStandardBody: ANY request body on POST /standards never produces a 5xx (a caller mistake is a 400 or a 422 problem, never an internal error) and every refusal is an RFC 7807 problem whose status matches. An accepted defi |
| `FuzzReadRoutes` | `internal/adapters/inbound/http` | FuzzReadRoutes: any path-segment / query combination on the read endpoints never produces a 5xx. A task type that is not exactly PICK, PACK or SLAM is a 400 problem; an unknown associate is a 404 problem; a malformed window degrad |
| `FuzzConsumersFulfillmentEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersFulfillmentEventData: a valid CloudEvents envelope around ANY data payload never panics the TaskCompleted consumer and follows the oracle in checkFulfillment. |
| `FuzzConsumersFulfillmentRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersFulfillmentRawMessage: any bytes on the topic never panic the consumer; a message that is not a valid CloudEvent is the classified poison error (ErrNotCloudEvent, dead-lettered once by handleMessage), and a valid one  |
| `FuzzConsumersFulfillmentOptionalFields` | `internal/adapters/inbound/kafka` | FuzzConsumersFulfillmentOptionalFields: the optional handling_unit / weight_g fields degrade leniently: a handling unit is one of EACH/CASE/PALLET or empty, a weight is absent or strictly positive, and neither ever panics. |
| `FuzzConsumersAnalyticsEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersAnalyticsEventData: a valid envelope around ANY data payload never panics the projector and always answers nil with never-failing fakes (deterministic problems are logged and skipped, never returned). A projecting typ |
| `FuzzConsumersAnalyticsRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersAnalyticsRawMessage: any bytes never panic the projector and are always answered nil (an invalid CloudEvent is logged and skipped, never returned: the consumer has no DLQ and Run commits past it); a rejected message t |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters are valid; an empty key, one longer than 128, or any key holding a control, DEL or non-ASCII character is not. |
| `TestMemoryStoreProjectionMatchesAModelProp` | `internal/adapters/outbound/analyticsstore` | TestMemoryStoreProjectionMatchesAModelProp: an arbitrary at-least-once stream of task, standard-defined and standard-revised facts (with repeated event ids and spelling variants of a task type) projects, for any query window and t |
| `TestLaborStandardsAndScoringFollowTheModelProp` | `internal/application/usecases` | TestLaborStandardsAndScoringFollowTheModelProp runs random sequences of definitions, revisions, completions (fresh and redelivered) and clock movements against the use cases and compares them with the model after every step, including the CloudEvents each accepted fact puts on the integration and analytics topics (none for a refused or redelivered command). |
| `TestLaborStandardsAndScoringFollowTheModelPropCoverage` | `internal/application/usecases` | Generator coverage of the service model (three pooled default-size runs): every definition outcome incl. each refusal kind, every recording outcome (scored, unscored, team lift, unit standard and fallback, redelivery, missing task id, measured / capped / out-of-order idle gap) and every scorecard signal. |
| `TestLaborStandardModelProp` | `internal/domain/standard` | Model-based test of the LaborStandard aggregate: construction, Supersede, Close and the team-lift declaration, legal and illegal, against an independent model (errors.Is + nothing changed on a refusal, full getter view, IsActiveAt / SecondsFor at the range and threshold edges, RehydrateForScope round trip). |
| `TestLaborStandardModelPropCoverage` | `internal/domain/standard` | Every command outcome (each refusal kind) ran and every non-initial state (CLOSED, a re-closed range) was reached at the default 100 checks. |
| `TestEventBuildersCarryExactlyTheirFieldsProp` | `internal/domain/shared` | Each event constructor yields its documented name and instant and carries every argument; WithHandling / WithSite set only their own fields on a copy, are idempotent and commute. |
| `TestTaskTypeParsersAgreeProp` | `internal/domain/shared` | TestTaskTypeParsersAgreeProp: for any string the strict and the lenient parser agree (strict accepts exactly what lenient maps to a non-empty type), only the exact upper-case literals are known, and a known type round-trips throug |
| `TestHandlingUnitParsersAgreeProp` | `internal/domain/shared` | TestHandlingUnitParsersAgreeProp: the strict parser accepts the empty string and the three literals, the lenient one maps everything else to the empty unit, and a unit round-trips through its string form. |
| `TestSiteCodeGrammarProp` | `internal/domain/shared` | TestSiteCodeGrammarProp: a site code is accepted iff it is valid UTF-8 of at most 32 code points with no whitespace (the empty code means every site); an accepted code is returned unchanged and re-validates to itself. |
| `TestNewForScopeEnforcesEveryInvariantInOrderProp` | `internal/domain/standard` | TestNewForScopeEnforcesEveryInvariantInOrderProp: the constructor refuses, in this order, a non-positive expected time, a travel component outside [0, expected], and a team lift on anything but a CASE standard; everything else yie |
| `TestIsActiveAtIsAHalfOpenRangeProp` | `internal/domain/standard` | TestIsActiveAtIsAHalfOpenRangeProp: a standard is active on [EffectiveFrom, EffectiveTo): from the instant it starts, never before, and never at or after the instant it was closed; closing never rewrites what it said. |
| `TestSupersedeClosesOnlyTheSameScopeProp` | `internal/domain/standard` | TestSupersedeClosesOnlyTheSameScopeProp: a revision closes its prior at the instant it starts when both have exactly the same scope; a prior of any other scope (task type, handling unit or site) is refused and left untouched. |
| `TestSecondsForUsesTheTeamLiftOnlyAboveTheThresholdProp` | `internal/domain/standard` | TestSecondsForUsesTheTeamLiftOnlyAboveTheThresholdProp: with a declared team lift, a known weight strictly above the threshold is scored against the team-lift time (and says so); a weight at or below it, an unknown weight and a st |
| `TestNewTeamLiftRefusesNonPositiveFiguresProp` | `internal/domain/standard` | TestNewTeamLiftRefusesNonPositiveFiguresProp: both figures must be strictly positive (threshold checked first). |
| `TestEfficiencyPctIsStandardOverActualProp` | `internal/domain/performance` | TestEfficiencyPctIsStandardOverActualProp: efficiency is nil (never 0, never NaN or Inf) exactly when the completion is unmeasurable (actual <= 0) or has no standard (standard <= 0); otherwise it is 100 * standard / actual, so the |
| `TestNewKeepsEveryFactAndRefusesEmptyIdsProp` | `internal/domain/performance` | TestNewKeepsEveryFactAndRefusesEmptyIdsProp: the aggregate echoes what it was given, refuses an empty event id (first) or task id with the documented errors, and Rehydrate trusts the persisted efficiency instead of recomputing it. |
| `TestClassifyTrendIsSymmetricAndNeverGuessesProp` | `internal/domain/performance` | TestClassifyTrendIsSymmetricAndNeverGuessesProp: a missing mean or fewer than 3 scored tasks is always INSUFFICIENT_DATA; otherwise swapping the recent and the baseline mean swaps IMPROVING and DECLINING (STABLE and INSUFFICIENT_D |
| `TestDetectCoachingFlagLooksOnlyAtTheLastThreeProp` | `internal/domain/performance` | TestDetectCoachingFlagLooksOnlyAtTheLastThreeProp: the flag needs at least 3 values and depends only on the last 3: all of them below 85. History before them never matters; one more value at or above 85 clears a raised flag; one m |
| `TestIdlePeriodCapsAtConstructionProp` | `internal/domain/idleness` | TestIdlePeriodCapsAtConstructionProp: an empty associate is refused first, then a gap that does not end strictly after it starts; otherwise Seconds is the whole seconds of the gap, clipped to the cap when a cap is positive, and Ca |
| `TestUtilizationPctIsTheBusyShareProp` | `internal/domain/idleness` | TestUtilizationPctIsTheBusyShareProp: nil when there is nothing to take a share of, otherwise 100 * task / (task + idle), which is within [0, 100], 100 with no idle time, 0 with no task time, never rises when idle time grows, and  |
| `TestUtilizationPctRefusesToFabricateProp` | `internal/domain/idleness` | TestUtilizationPctRefusesToFabricateProp: whenever the totals are not positive the answer is nil, never 0. |
| `TestHourBucketIsTheUTCHourOfTheInstantProp` | `internal/analytics/report` | TestHourBucketIsTheUTCHourOfTheInstantProp: the bucket is never after the instant, less than an hour before it, UTC, on a whole hour, idempotent, and the same whatever zone the instant is expressed in. |
| `TestNormalizeTaskTypeIsACanonicalFormProp` | `internal/analytics/report` | TestNormalizeTaskTypeIsACanonicalFormProp: the result is never empty, has no outer whitespace, is idempotent, ignores case and surrounding whitespace, and a blank input is the explicit UNCLASSIFIED bucket (never an error or ""). |
| `TestBuildTotalsAreTheSumOfTheRowsProp` | `internal/analytics/report` | TestBuildTotalsAreTheSumOfTheRowsProp: the headline and every per-task-type bar are sums of the raw counters (never an average of averages), a mean is nil exactly when its denominator is zero, unscored is recorded - scored, the ba |
| `TestBuildDoesNotDependOnInputOrderProp` | `internal/analytics/report` | TestBuildDoesNotDependOnInputOrderProp: shuffling the rows changes neither the totals nor the bars, and the input slice is never reordered or modified. |

## Model-based coverage

Classes follow the fleet rule (`.claude/rules/fleet/property-and-fuzz-testing.md`, section 1): A stateful aggregate
with commands (model-based test), B pure policy / value object (stateless properties), C read model (replay), D
untrusted-input decoder (fuzz), E nothing to test.

| Package | Class | What it holds | Test |
|---|---|---|---|
| `internal/domain/standard` | A | `LaborStandard` aggregate: construction invariants, `Supersede`, `Close`, `IsActiveAt`, `SecondsFor`, `TeamLift`, `Rehydrate*` | `TestLaborStandardModelProp` + `...PropCoverage` (new), plus the wave-1 stateless properties |
| `internal/domain/performance` | B | `TaskPerformance` is an immutable, event-sourced fact (constructor + getters, no command methods); `ClassifyTrend` / `DetectCoachingFlag` are pure policies | wave-1 properties (efficiency oracle, constructor order, trend symmetry, coaching window); its lifecycle is driven by the application model below |
| `internal/domain/idleness` | B | `IdlePeriod` immutable value (capping at construction) and `UtilizationPct` | wave-1 properties |
| `internal/domain/shared` | B / D | task type, handling unit and site code parsers; domain event builders | wave-1 parser properties; `TestEventBuildersCarryExactlyTheirFieldsProp` (new) |
| `internal/application/usecases` | A (service) | `DefineStandard`, `RecordTaskPerformance` (idempotent on the CloudEvents id), the read use cases | `TestLaborStandardsAndScoringFollowTheModelProp` (upgraded) + `...PropCoverage` (new) |
| `internal/analytics/report` | B | report builder | wave-1 properties |
| `internal/adapters/outbound/analyticsstore` | C | analytics projection | wave-1 `TestMemoryStoreProjectionMatchesAModelProp` (at-least-once stream with repeated ids) |
| inbound REST / MCP / A2A / Kafka adapters | D | request and message decoders | the wave-1 fuzz targets above |

`t.Repeat` reaches every state of both models (the aggregate has two states per standard, OPEN and CLOSED, plus a
re-closed range), so no explicit step loop was needed. Both coverage twins were run 200 times at the default 100
checks (`go test -run Coverage -count=200`) with no miss.

Upgrades to the wave-1 service model (`labor_model_prop_test.go`):

- The scorecard trend and coaching flag were predicted with `performance.ClassifyTrend` / `DetectCoachingFlag`
  themselves (the model called the code under test). They are now written out from the ADR in the test
  (`propTrend`, `propCoaching`).
- Every published event is teed through the real `IntegrationPublisher` and `AnalyticsPublisher` encoders (nil
  writers) and `cloudevents.Decode`: an accepted definition or completion puts exactly one CloudEvent on each topic
  with the predicted `type` (Defined vs Revised), `subject` (the standard id; the associate, or the task id for an
  unattributed task), partition key (task type; associate on the integration stream), `time` and JSON-null
  `efficiency_pct` / `idle_seconds_before`; ids are never minted twice; a refused definition, a completion
  without a task id and a redelivered event id put nothing on the wire.
- A generator-coverage twin (see the property table).

Every new or upgraded property was checked against a hand mutation (15 mutants via `go test -overlay`, all killed
and shrunk): supersede across units/sites, supersede that closes nothing, a re-close ignored, active at the end
instant, Rehydrate keeping version 0, the constructor dropping the site, a team lift at exactly the threshold, a
revision published as Defined, an empty subject for an unattributed task, the integration stream keyed by task
type, an uncapped idle gap, coaching over two tasks, a 10-point declining threshold, `Revised.WithSite` dropping the
site, `TaskPerformanceRecorded` losing the idle gap.

## Not covered, and why

- `Consumer.handleMessage` (retry/backoff, DLQ publish, offset commit) needs a live `kafka-go` reader and writer; the fuzz targets drive `cloudevents.Decode` + `handleFulfillmentEvent` (everything the message can influence) and leave the broker plumbing to the existing integration tests. Same for `AnalyticsConsumer.Run`.
- Postgres repositories, the transactional outbox and the Idempotency-Key middleware against a real database: integration tests (testcontainers) cover them. Docker was not available in this session, so `make check-all` ran without them.
- Local fakes only (AGENTS.md non-negotiable 1): no sibling REST/MCP call is made by any test added here.

## Findings

- Kit fix (pure bug fix): the A2A `decodeStrict` used `dec.More()` to reject trailing data, which is false before a closing bracket, so a skill request such as `{}}` was accepted; it now requires the next token to be EOF (`internal/adapters/inbound/a2a/skills.go`, covered by `FuzzDecodeStrictAcceptsOnlyOneJSONValue`).

## Observations (behavior left unchanged; for the owner)

- **`LaborStandard.Close` / `Supersede` do not guard an already-closed standard.** A second `Close`, or a
  `Supersede` of a prior that is already closed, rewrites `EffectiveTo`; `Close` also accepts an instant before
  `EffectiveFrom` (an empty range), and a standard may supersede itself. ADR 0004's append-only history is
  therefore protected only by `DefineStandard`, which supersedes the currently open standard of the scope and
  nothing else. The model test pins today's behaviour (the last close wins, state RECLOSED); a guard
  (`ErrAlreadyClosed`) would be a domain contract change for the owner.

- **Deterministic poison TaskCompleted is retried before it is dead-lettered.** `handleFulfillmentEvent` returns an error for `data` that is not a JSON object (a JSON decode error) and for an object with no `task_id` (`performance.ErrEmptyTaskId`). Both are deterministic, but `handleMessage` treats them like a transient failure: three attempts with 100 ms to 2 s jittered backoff, then the DLQ. Only an invalid CloudEvent envelope skips the retries. The fuzz oracle allows exactly these two errors for a TaskCompleted and nothing else.
- **Fixed in the PR `fix/labor-window-bound`: utilization window overflow.** A2A `task_type_status` (`windowSeconds`) and the MCP `get_task_type_utilization` tool converted with `time.Duration(windowSeconds) * time.Second`; a value above 9 223 372 036 overflowed `int64` nanoseconds and silently fell back to the 1 h default window. Both now go through `usecases.WindowFromSeconds`: a count above `usecases.MaxWindowSeconds` (9 223 372 036) is refused (A2A: 400 `invalid-argument` "windowSeconds must not exceed 9223372036"; MCP: tool error with the same text); a non-positive MCP count still means the 1 h default, now without going through the multiplication. The fuzz oracles assert the refusal above the bound and the echoed window at and below it. REST is unchanged: `window` is a Go duration string, `time.ParseDuration` already rejects overflow and the documented behaviour of that knob is to degrade to the default.
- **REST `POST /standards` body decoding is lenient.** `decodeJSON` decodes the first JSON value and ignores both trailing data and unknown fields (unlike the A2A skill arguments, which are strict). `FuzzDefineStandardBody` therefore asserts only "never a 5xx, every refusal is a matching RFC 7807 problem, every 201 reads back identically", not strictness.
- **In-memory dev wiring, nil `UnitOfWork`.** If `RecordTaskPerformance` fails validation (e.g. empty task id) after `MarkProcessed`, the event id stays claimed, so a corrected redelivery with the same id would be dropped as a duplicate. The Postgres `UnitOfWork` rolls the claim back (documented in the use case); the model test therefore never reuses the id of a refused request.

- cloudevents.Decode tolerates member order and numbers beyond float64 inside `data` (harness-template decision 0003): the SDK failed the envelope, dropped the members after `data` or cut `data` short, so a valid event was rejected as not-a-CloudEvent. `cloudevents_order_test.go` pins it.
