# `@ScheduleOn` Event Consumption Strategies, Filters and Correlation - Design Specification

**Date:** 2026-11-23
**Status:** Accepted
**Issue:** [#630](https://github.com/quarkiverse/quarkus-flow/issues/630) (follow-up of [PR #612](https://github.com/quarkiverse/quarkus-flow/pull/612), [review thread](https://github.com/quarkiverse/quarkus-flow/pull/612#discussion_r3389596836))
**Spec:** [`listen` / `to`](https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#listen), [event consumption strategy](https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#event-consumption-strategy), [event filter](https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#event-filter), [correlation](https://github.com/serverlessworkflow/specification/blob/main/dsl-reference.md#correlation)

## Context

`@ScheduleOn(event = "<type>")` generates a schedulable workflow (`<Iface>Schedulable extends AbstractSchedulableFlow`) whose descriptor is hard-wired to `schedule.on(one(with(type(value))))`.
Users can only:

- match on the CloudEvent `type`;
- use the implicit `one` strategy;
- bind a single event's `data` into the agent method parameters.

The spec's `schedule.on` takes a full `ListenTo` (`one` / `all` / `any`, each made of event filters with `with` + `correlate`).
The issue asks `@ScheduleOn` to expose that model.

### What the engine (serverlessworkflow SDK 7.35.4) actually supports at *schedule* time

Checked against the SDK sources.
The findings were made on SDK 7.35.4; quarkus-flow has since moved to Open Workflow SDK 8.0.0-CR3 (`cloud.openworkflow.sdk`), which fixes finding 1 below and none of the others.
SDK 8.0.0-CR4 (published 2026-12-18) also fixes extension attributes and filters without `type`, but quarkus-flow does not use it yet: see *SDK 8.0.0-CR4* below.
A schedule trigger is registered by `ScheduledEventConsumer` via `EventConsumer.register(builder, consumer)`, i.e. with **`workflow = null` and `task = null`**, because no instance exists yet.

| Capability | Fluent DSL | Engine at schedule time | Notes |
|---|---|---|---|
| `one` | yes | **works** | current behavior |
| `any` (with filters) | yes | **works** | each matching event starts an instance |
| `any` (no filters = any event) | yes | **broken**, endless loop with lifecycle events still in 8.0.0-CR4 ([sdk-java#1889](https://github.com/open-workflow-specification/sdk-java/issues/1889)) | registered like a filter without `type` (next row) |
| filter without `type` | yes | **broken in 8.0.0-CR3**, **fixed in 8.0.0-CR4** ([sdk-java#1889](https://github.com/open-workflow-specification/sdk-java/issues/1889)) | other attributes ignored, one such listener per application, endless loop with lifecycle events. See *Filters without `type`* below |
| `all` | yes | **works** | events aggregated by one `AllStrategyCorrelationInfo` per definition (SDK 8.0.0-CR1+); instance input is a *collection* of N event models. See the `all` findings below for input shape, event order and pairing |
| filter `type`, `subject`, `id`, `datacontenttype` | yes | **works** | literal equality |
| filter `source` literal URI | yes | **works** | |
| filter `source` runtime expression | yes | **works** | jq scope is null-safe: `.` is the source string, but `$workflow`, `$context`, `$secret`, `$input` are **not** available |
| filter `data` runtime expression | yes | **works** | same scope limitation (`.` = event data) |
| extension attributes | via `additionalProperties` | **broken in 8.0.0-CR3** (also in `listen`), **fixed in 8.0.0-CR4** | the attributes map is evaluated as an object expression and converted to `Boolean`, which throws; never compared with the event extensions. Fixed by [sdk-java#1916](https://github.com/open-workflow-specification/sdk-java/pull/1916) (merged 2026-12-16). See *Not exposed* below |
| `correlate` (`from` / `expect`) | yes | **broken**, and **not meaningful** at schedule time | `CorrelationPredicate` dereferences `workflow.definition()` / `workflow.instance()` / `task` → NPE with a null workflow (up to 8.0.0-CR3). 8.0.0-CR4 no longer throws, but does not correlate either. Correlation compares events against an instance, and none exists yet. See *Not exposed* below |
| `all` + grouping by event values | n/a | **not in the spec** | `InMemoryAllStrategyCorrelationInfo` pairs the *first* pending event of each filter. Grouping the events of an `all` by a value they share (e.g. the same order id) is event-to-event matching, not the spec's correlation |

Additional engine findings for `all`, even without correlation:

1. **Shared in-memory state (fixed in SDK 8.x).** On SDK 7.35.4 the default `AllStrategyCorrelationInfoFactory` returned a JVM-wide singleton, and `init(...)` *overwrote* its state, so two `all`-scheduled workflows in the same app (without a persistence module) clobbered each other's pending events.
   Reported upstream as [sdk-java#1868](https://github.com/open-workflow-specification/sdk-java/issues/1868) and fixed by [sdk-java#1872](https://github.com/open-workflow-specification/sdk-java/pull/1872) (SDK 8.0.0-CR1+, no 7.35.x backport): `InMemoryAllStrategyCorrelationInfo.instance()` now returns a new instance per definition.
   quarkus-flow uses 8.0.0-CR3, so it relies on the SDK default. Persistence modules (`jpa`, `redis`) still replace the factory via `FlowPersistenceApplicationBuilderCustomizer`.
2. **Input shape.** For `all`, the instance input is a `WorkflowModelCollection` of N events, not one CloudEvent.
   A generated `consume(CloudEvent)` that binds a single event cannot bind it (handled by the binding rule in section 4).
3. **Event order not guaranteed.** `InMemoryAllStrategyCorrelationInfo#correlate` collects the matched events in a `HashMap` keyed by filter, and `ScheduledEventConsumer#start(Map)` builds the input from its `values()`.
   So the events in the input do not follow the filter declaration order.
4. **Pairing ignores the event data.** Pending events are kept per filter, and each instance takes one pending event of every filter: the oldest one with the default in-memory factory, in no guaranteed order with JPA (query without `order by`) and Redis (keys read with `SCAN`).
   Events that belong together in business terms (e.g. the same order id) are not grouped (see the `all` + grouping row above).
5. **Pending events are in memory.** With the default factory, events waiting for the rest of their group are lost on restart. The persistence modules provide their own `AllStrategyCorrelationInfo` (see *Open questions*).

These findings were confirmed by running them (see *Verification*).

#### SDK 8.0.0-CR4

quarkus-flow does not compile with 8.0.0-CR4 yet (jq API change in `PrioritizedJQExpressionFactory`); the upgrade is in progress in [#1262](https://github.com/quarkiverse/quarkus-flow/pull/1262).
#630 waits for that upgrade.
Checked on 2026-12-28 by running `schedule.on` definitions with the plain SDK 8.0.0-CR4:

| Scenario | Result on 8.0.0-CR4 |
|---|---|
| Extension attribute equal / different / absent | matches / skipped / skipped, as expected |
| Filter without `type`, only `source` or only `data`, event not matching | skipped, as expected |
| Two definitions without `type` (sources A and B), event from A | A = 1, B = 0, as expected |
| Lifecycle events enabled, only `source: https://shop.example`, one event | 1 instance, as expected |
| Lifecycle events enabled, `any: []`, one event | **endless loop** (1762 instances in 1 s): the lifecycle events of the instances match too |
| `correlate` with `from` only | the value is compared with itself: every event with a non-null value starts an instance |
| `all` with `from` only, events with order ids 42 and 43 | **one instance with both events**: they are not grouped |
| `correlate` with `expect: "42"` (constant), event with `"42"` | **0 instances**: the constant is evaluated as a jq expression. `expect: ${ "42" }` works |
| `correlate` with `expect: ${ .data.orderId }` | evaluated against the event itself: always matches |
| `correlate` with `expect: ${ $context.orderId }` | 0 instances, "Variable $context is not defined" logged as an error |

## Decision

### 1. Annotation API: nested annotations named after the spec, `event` kept as shorthand

Add an `on` member to `@ScheduleOn`.
Each annotation, member and attribute name follows the spec schema (`schedule.on` → `eventConsumptionStrategy` → `eventFilter` (`with`) → `eventProperties`):

```
@ScheduleOn(on = @EventConsumptionStrategy(
    all = {
        @EventFilter(
            with = @EventProperties(
                type   = "com.example.shop.order.placed",
                source = "https://shop.example/orders",   // literal URI, or "${ ... }" expression
                data   = "${ .total > 100 }")),            // runtime expression over event data
        @EventFilter(
            with = @EventProperties(type = "com.example.shop.payment.confirmed"))
    }))
@SequenceAgent(...)
Result fulfil(@V("order") Order order, @V("payment") Payment payment);
```

`eventFilter.correlate` and the CloudEvent extension attributes of `eventProperties` are **not exposed**; see *2. Not exposed: correlation and extension attributes*.

| Spec | Annotation | Note |
|---|---|---|
| `schedule.on` | `@ScheduleOn(on = ...)` | |
| `eventConsumptionStrategy` (`one` / `all` / `any`) | `@EventConsumptionStrategy(one, all, any)` | No enum: the strategy is whichever member is set; exactly one must be set |
| `one: eventFilter` | `one = @EventFilter(...)` | Array, validated to size 1 (annotation members cannot be optional single annotations) |
| `any: []` (any event) | not exposed | Endless loop with lifecycle events, still on SDK 8.0.0-CR4 (section 2) |
| `eventFilter.with` | `with = @EventProperties(...)` | |
| `eventProperties`: `id`, `source`, `type`, `time`, `subject`, `datacontenttype`, `dataschema`, `data` | same names, same lowercase spelling | A filter without `type` is rejected at build time (section 2); `source`, `dataschema`, `time` accept a literal or a `${ }` expression; `data` is an expression |
| additional properties (CloudEvent extensions) | not exposed | See section 2 |
| `eventFilter.correlate` | not exposed | See section 2 |

Also not exposed: `any.until` (the SDK's `ScheduledEventConsumer` ignores it for schedules) and `schedule.after` (relative to a previous run's completion, not meaningful for an agent trigger).

`EventConsumptionStrategy`, `EventFilter` and `EventProperties` share simple names with `cloud.openworkflow.sdk.api.types`.
Accepted: the packages differ, agent interfaces rarely import SDK types, and the processor uses fully qualified names.

- `@ScheduleOn(event = "x")` stays and is defined as sugar for `on = @EventConsumptionStrategy(one = @EventFilter(with = @EventProperties(type = "x")))`.
  No breaking change.
- `event`, `on`, `cron`, `every`: still exactly one, enforced at build time (existing rule extended).
- `source` / `dataschema` / `time`: a `${ ... }` value is a runtime expression, anything else is a literal.
  This is explicit instead of the SDK's `source(String)` heuristic, so `"orders"` is not silently treated as an expression.
Build-time validation (fail fast, with method coordinates in the message):

- Exactly one of `one`, `all`, `any` is set; `one` has exactly one filter.
- Every filter declares `type` (SDK limitation, not a spec rule; see *Filters without `type`* in section 2).
- Expression members must be wrapped in `${ }`.
- The resulting `ListenTo` parses with the SDK model, so invalid literals (URIs, dates) fail the build instead of the startup.

### 2. Not exposed: correlation and extension attributes

Both are part of the spec's event filter, and both are **left out of the annotation API** instead of being exposed and rejected at build time.
An annotation member that can only fail the build is noise in the API and in IDE completion, and it commits us to a shape before we know what the spec and the SDK will support.
Adding an annotation member later is not a breaking change, so leaving them out now costs nothing.

They are left out for different reasons, and they unblock differently:

| | Correlation (`eventFilter.correlate`) | Extension attributes (`eventProperties` additional properties) |
|---|---|---|
| Spec | **Not meaningful** for `schedule.on`. The schema allows it (same `eventFilter`), but correlation compares events against an instance: `expect` is evaluated against the instance data, and without `expect` "the first extracted value will be used as the correlation's expectation", stored in the instance. `schedule.on` only decides *when* an instance is created ([spec#971](https://github.com/open-workflow-specification/specification/issues/971), [spec#972](https://github.com/open-workflow-specification/specification/issues/972)). Case by case: a constant `expect` is just a filter (`data: ${ .orderId == "42" }`); an `expect` expression has nothing to reference (at most `$workflow.definition`, [sdk-java#1920](https://github.com/open-workflow-specification/sdk-java/issues/1920), again a filter); `from` alone with `one` / `any` has no later event to compare, since each event starts its own instance; with `all`, the values would come from the events themselves, which is event-to-event grouping and would need its own spec proposal | **Clear**: "Additional properties can be supplied, see the CloudEvents specification", i.e. extension context attributes compared with the given value |
| SDK 7.35.4 | **Broken at schedule time**: `ScheduledEventConsumer` registers with `workflow = null`, `task = null`, and `AbstractTypeConsumer`/`CorrelationPredicate` dereference both: every matching event throws NPE on consumption and no instance starts (with `from` or `from` + `expect`); with `from` only, closing the application also throws NPE, logged as a warning by `safeClose`. `InMemoryAllStrategyCorrelationInfo` pairs the first pending event of each filter, ignoring correlation values | **Broken everywhere** (`listen` too): `DefaultCloudEventPredicate` evaluates the attributes map as an object expression and converts the result to `Boolean`, which throws `IllegalArgumentException: Cannot deserialize value of type java.lang.Boolean from Object value`; the event is never matched. Reproduced on 2026-12-01 with a plain `listen` task |
| Unblocked by | **Not supported for now**: it needs defined semantics in the spec first. [sdk-java#1922](https://github.com/open-workflow-specification/sdk-java/issues/1922) asked the SDK to reject `correlate` in `schedule.on` at validation time. It was closed with [sdk-java#1917](https://github.com/open-workflow-specification/sdk-java/pull/1917), which removes the NPE but does not reject it (see *SDK 8.0.0-CR4*). Which expression arguments exist in `schedule.on` is discussed in [spec#1227](https://github.com/open-workflow-specification/specification/issues/1227) (on hold) | An SDK bug fix ([sdk-java#1888](https://github.com/open-workflow-specification/sdk-java/issues/1888); no spec change needed). **Fixed** by [sdk-java#1916](https://github.com/open-workflow-specification/sdk-java/pull/1916) and released in 8.0.0-CR4: waiting for quarkus-flow to use it |
| Adding it to quarkus-flow | **Not supported for now**: no `@Correlation` annotation. If the spec ever adds grouping for `all`, it would be a new member designed from that proposal | `@Extension(name, value)` as `@EventProperties(extensions = ...)`, the only name the spec does not provide. ITs for literal match and mismatch |

#### Filters without `type`

The spec does not require `type`: an event filter only needs "at least one property".
`type` is an attribute of `@EventProperties`, but a filter without it is **rejected at build time**, because the SDK mishandles it.
Reproduced on 2026-12-01 with SDK 7.35.4.Final:

| Scenario | Expected | Actual |
|---|---|---|
| `schedule.on` with only `source: https://other.example`, event from `https://shop.example` | 0 instances | 1 |
| `schedule.on` with only `data: ${ .orderId == "nope" }`, event with `orderId = 42` | 0 instances | 1 |
| Two definitions without `type` (sources A and B), event from A | A = 1, B = 0 | A = 0, B = 1 |
| Lifecycle events enabled, only `source: https://shop.example`, one event | 1 instance | 5240 instances in 1 s |

Causes:

- `AbstractTypeConsumer#register` registers a filter without `type` through `registerToAll(consumer)` with the raw consumer and an `ALWAYS_TRUE` predicate, so the other attributes are never evaluated.
- `registerToAll` keeps a single consumer per application (`AtomicReference#set`), both in the SDK `InMemoryEvents` and in quarkus-flow's `FlowMessagingConsumer`, so the last registered filter wins.
- Since the filter matches every event, it also matches the lifecycle events of the instances it starts, so the workflow triggers itself endlessly.

Fixed by [sdk-java#1917](https://github.com/open-workflow-specification/sdk-java/pull/1917) in SDK 8.0.0-CR4: the attributes are evaluated, and the SDK registers one consumer that dispatches to every filter without `type`, so `FlowMessagingConsumer` does not need to change.
Once quarkus-flow uses it, the build-time check can be removed.
`any` without filters stays unsupported: it still matches the lifecycle events of the instances it starts.

### 3. Transport build time → runtime: serialized spec `ListenTo` (JSON)

The deployment processor turns the annotation into the SDK's own `cloud.openworkflow.sdk.api.types.ListenTo` POJO, serializes it to JSON, and the generated subclass returns that string from a new `listenTo()` method.
`AbstractSchedulableFlow.descriptor()` deserializes it and sets `schedule.on`.
The `ScheduleType` / `value()` pair stays for `cron` / `every`.

### 4. Binding events to agent method parameters

| Strategy | Instance input | Binding rule |
|---|---|---|
| `one`, `any` | one event | unchanged: single param = whole `data`; multiple params = `data` fields by parameter name |
| `all` | N events | the `data` objects of all matched events are **shallow-merged**, then bound with the same rule as above. A duplicate top-level key across events fails the instance with a clear error (no silent last-wins). The events arrive in no guaranteed order (`all` finding 3), but since keys never collide, the order does not change the bound values. |

**Future work:** a method parameter of type `List<CloudEvent>` (or `CloudEvent`) receiving the raw event(s) unmodified — an escape hatch for payloads that do not merge cleanly, and a way to read event attributes (`source`, `subject`, extensions, ...).
Not implemented in #630: such a parameter is converted from the event data like any other parameter, so the execution fails at runtime (`CloudEvent`: the data is read as a CloudEvent envelope, "Missing mandatory specversion attribute"; `List<CloudEvent>`: the merged data object cannot be converted to a list).
Tracked as a follow-up issue (quarkus-flow issue: TBD).
Adding it later is non-breaking.

`cron` / `every` keep the "must be parameterless" rule.

### 5. Delivery in phases

**Phase 1 — ship now (engine already supports it):**
- `one` (explicit), `any` (with filters), `all` without correlation.
- Filters: `type` (a filter without it is rejected, section 2), `id`, `source` (literal + expression), `time`, `subject`, `datacontenttype`, `dataschema`, `data` expression.
- No quarkus-flow aggregator for `all`: the SDK 8.x default creates one `AllStrategyCorrelationInfo` per definition ([sdk-java#1872](https://github.com/open-workflow-specification/sdk-java/pull/1872)).
  A temporary per-definition aggregator was needed on SDK 7.35.4 and was dropped when quarkus-flow moved to SDK 8.0.0-CR3.

**Later, each independent of the other (see section 2):**
- Extension attributes: after the upgrade to SDK 8.0.0-CR4, add `@Extension`.
- Filters without `type`: after the upgrade to SDK 8.0.0-CR4, remove the build-time check.

**Not supported for now:** correlation, since it has no meaning without an instance (section 2).

## Alternatives considered

### A. How to expose the model in the annotation

| Option | Pros | Cons |
|---|---|---|
| **Nested annotations (chosen)** | Compile-time checked, IDE completion, mirrors spec structure, fully build-time | Verbose; Java annotations cannot express everything (e.g. `until`), so the subset is fixed by us |
| Flat members on `@ScheduleOn` (`types[]`, `strategy`, `source`, `data`) | Minimal, very readable for simple cases | Cannot express per-filter source/data/correlation for `all`/`any` — fails the acceptance criteria |
| String reference to a YAML/JSON `listen.to` snippet (`on = "classpath:..."`) | 100% spec fidelity incl. `until`; zero mapping code | No type safety; another file to keep in sync; errors surface later; inconsistent with the annotation-first agentic API |
| CDI producer returning a fluent-DSL `ListenTo` (`on = "beanName"`) | Full fluent-DSL power, runtime-dynamic | Trigger no longer visible on the method; schedule can no longer be validated at build time; extra indirection |

Nested annotations are the only option that meets the acceptance criteria while staying declarative.
The string-reference option is a reasonable *future* escape hatch for `until` and is not blocked by this design.

### B. Build time → runtime transport

| Option | Pros | Cons |
|---|---|---|
| **Serialized spec `ListenTo` JSON (chosen)** | 1:1 with the spec; reuses SDK Jackson model; trivial Gizmo (return a constant string); easy to assert in deployment tests | JSON parse at startup (once per schedulable workflow, negligible) |
| Gizmo-generated calls into the fluent builder | No parsing | Large, fragile bytecode generation for nested lambdas; hard to test |
| Runtime records (`EventFilterSpec`, ...) instantiated via Gizmo | Typed | Parallel model duplicating the SDK types; more Gizmo code than JSON |

### C. `all` input binding

| Option | Pros | Cons |
|---|---|---|
| **Shallow merge + fail on duplicate key (chosen)** | Reuses the existing "bind by parameter name" rule; natural for event pairs carrying different entities | Requires payloads to be JSON objects with disjoint top-level keys |
| Positional: param *i* ← event *i* | Simple, no collisions | Couples parameter order to filter order; breaks with `@MemoryId` and extra params |
| Only `List<CloudEvent>` | Most flexible | Pushes parsing into agent code, which defeats the declarative API |

### D. Correlation delivery

| Option | Pros | Cons |
|---|---|---|
| **Leave correlation out for now: not meaningful in `schedule.on` (chosen, 2026-12-16)** | Matches what correlation means in the spec (event against instance); no semantics invented; smallest scope | The #630 correlation acceptance criterion is not met by #630; grouping the events of an `all` by a shared value stays unsupported |
| Wait for the spec, then the SDK (previous choice) | Semantics decided where they belong; benefits YAML/DSL users too | Waits for an answer to a question that has none: without an instance there is nothing to correlate against |
| Implement in quarkus-flow: strip `correlate` from filters given to the engine and correlate in a custom `AllStrategyCorrelationInfo` | Ships in one go | Invents semantics the spec does not define; diverges from YAML-defined workflows; must be re-done for JPA/Redis factories |

### E. Unsupported spec features in the annotation API (correlation, extension attributes)

| Option | Pros | Cons |
|---|---|---|
| **Leave them out of the API (chosen)** | API only shows what works; no shape committed before the spec/SDK answer; adding members later is non-breaking | Users who look for them do not find them (documented instead) |
| Expose them and reject at build time | Shape visible early; clear error message | Members that can only fail the build; shape may have to change after the spec answer (breaking) |
| Expose them and pass them to the engine | No quarkus-flow code to lift later | Correlation throws NPE and drops events; extensions throw and never match |

## Verification

The engine findings above were checked by running them, not only by reading the SDK sources:

| Finding | How | Result |
|---|---|---|
| `any` starts one instance per matching event; `data` expression, `source` literal and `source` expression filters match and skip as expected | ITs in `langchain4j/integration-tests` | Confirmed |
| Two `schedule.on(all(...))` workflows in one app without persistence clobber each other (shared singleton) | IT `two_all_triggers_in_the_same_application_do_not_interfere`, first against a per-definition aggregator, now against the SDK 8.0.0-CR3 default | Reported as [sdk-java#1868](https://github.com/open-workflow-specification/sdk-java/issues/1868), fixed in 8.x by [sdk-java#1872](https://github.com/open-workflow-specification/sdk-java/pull/1872) |
| `correlate` in `schedule.on` throws NPE and drops events | SDK reproducer on 7.35.4.Final, 8.0.0-CR1, 8.0.0-CR3 and `main` | [sdk-java#1922](https://github.com/open-workflow-specification/sdk-java/issues/1922), closed by [sdk-java#1917](https://github.com/open-workflow-specification/sdk-java/pull/1917): no NPE in 8.0.0-CR4, but still no correlation |
| Extension attributes in a filter throw and never match, in `listen` too | SDK reproducer on 7.35.4.Final, 8.0.0-CR1 and `main` (before the fix) | [sdk-java#1888](https://github.com/open-workflow-specification/sdk-java/issues/1888), fixed in 8.0.0-CR4 by [sdk-java#1916](https://github.com/open-workflow-specification/sdk-java/pull/1916) |
| A filter without `type` ignores its other attributes | SDK reproducer on 7.35.4.Final, 8.0.0-CR1 and `main` (before the fix) | [sdk-java#1889](https://github.com/open-workflow-specification/sdk-java/issues/1889), fixed in 8.0.0-CR4 by [sdk-java#1917](https://github.com/open-workflow-specification/sdk-java/pull/1917) |
| Behavior of `correlate`, extension attributes and filters without `type` on 8.0.0-CR4 | SDK reproducer on 8.0.0-CR4, 2026-12-28 | See *SDK 8.0.0-CR4* |

## Test plan (acceptance criteria)

- **Deployment tests** (`langchain4j/deployment`): annotation → JSON `ListenTo` mapping for each strategy and filter kind; every build-time validation error.
- **Unit tests** (`langchain4j/runtime`): the `all` merge, in any event order, and its errors (same top-level field in two events, data that is not a JSON object).
- **ITs** (`langchain4j/integration-tests`, events published via `EventPublisher`, LLM mocked with WireMock): `one`, `any`, `all` (two events → one run, merged binding), `data` filter, `source` literal, `source` expression, `subject` filter.
  Extension attribute ITs when they are added (section 2).
- `SchedulerTriggeredFlowsIT` and existing `event = "..."` users stay green (shorthand regression).

## Documentation

`docs/modules/ROOT/pages/schedule-agentic-workflows.adoc`: new section "Advanced event triggers" with one example per strategy and filter kind; table mapping annotation members to spec `listen.to` fields; the jq-scope limitation (`.` only, no `$workflow`/`$context`/`$secret` at trigger time); the `all` binding rule; a short *Limitations* section listing correlation (including grouping in `all`), extension attributes and filters without `type` as not supported yet.

## Consequences

- `@ScheduleOn` reaches spec parity for event triggers except correlation, extension attributes, filters without `type` and `any` without filters (section 2), `until` (not meaningful for a schedule trigger) and URI templates in `source` (SDK 8.0.0-CR3 throws "Template not supported here yet"; fixed in 8.0.0-CR4 by [sdk-java#1912](https://github.com/open-workflow-specification/sdk-java/pull/1912)).
- Adding extension attributes later is non-breaking (new annotation and member); they depend on the upgrade to SDK 8.0.0-CR4.
- Correlation is not supported for now: it has no meaning without an instance. Adding it later is non-breaking.

## Open questions

1. `all` with persistence: should pending (partial) event groups survive restarts?
   The JPA/Redis factories already persist them; the in-memory one does not.
