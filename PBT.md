# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzDecodeStrictAcceptsOnlyOneJSONValue` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictAcceptsOnlyOneJSONValue: any bytes either decode or are rejected; an accepted document is one JSON value (trailing data, including a stray closing bracket, is never accepted), or empty (documented: an absent docume |
| `FuzzAnswerSkillRequest` | `internal/adapters/inbound/a2a` | FuzzAnswerSkillRequest: whatever text a delegating agent puts in the first message part, answer never panics and always replies with one envelope that carries exactly one of data or problem; input that is not a JSON document is ne |
| `FuzzDecodeStrictSkillArgs` | `internal/adapters/inbound/a2a` | FuzzDecodeStrictSkillArgs: the strict decoder, aimed at the real argument structs, never panics and accepts only a single JSON document (or an absent one); unknown fields are refused. |
| `FuzzParseRequiredTime` | `internal/adapters/inbound/a2a` | FuzzParseRequiredTime: a timestamp argument is accepted exactly when it is a non-blank RFC3339 time, and the accepted value re-formats to a time that parses to the same instant. |
| `FuzzParseOrderResourceURI` | `internal/adapters/inbound/mcp` | FuzzParseOrderResourceURI: only warehouse://order-management/orders/{id} with a non-empty, slash-free id is accepted, and then the id is exactly the remainder; an accepted URI is reproduced by joining the prefix and the id. |
| `FuzzDecodeJSONReceiveOrder` | `internal/adapters/inbound/http` | FuzzDecodeJSONReceiveOrder: any request body either decodes (exactly when the first JSON value decodes into the receive-order request) or is answered with a 400 application/problem+json carrying a JSON problem; it never panics. de |
| `FuzzAnalyticsConsumerEventData` | `internal/adapters/inbound/kafka` | FuzzAnalyticsConsumerEventData: a well-formed CloudEvent envelope around ANY data payload never panics the projector; the only errors allowed are the classified deterministic ones (which Run logs and skips), never a store failure. |
| `FuzzAnalyticsConsumerRawMessage` | `internal/adapters/inbound/kafka` | FuzzAnalyticsConsumerRawMessage: any bytes never panic the projector; a non-CloudEvent is reported as cloudevents.ErrNotCloudEvent (Run logs it at WARN and moves on). |
| `FuzzConsumersHandleEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleEventData: a well-formed CloudEvent envelope around ANY data payload and subject never panics a consumer and never makes it return an error. Deterministic failures are dead-lettered (or skipped) and committed. |
| `FuzzConsumersHandleRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a consumer and never make it return an error (a non-CloudEvent is dead-lettered or skipped, then committed). |
| `FuzzRepromiseConsumerEventData` | `internal/adapters/inbound/kafka` | FuzzRepromiseConsumerEventData: the fulfillment consumer (TaskCPTMissed / PackageManifested -> RepromiseOrder over a real seeded order) never panics and returns nil for a valid envelope around any data. Data that does not decode i |
| `FuzzRepromiseConsumerRawMessage` | `internal/adapters/inbound/kafka` | FuzzRepromiseConsumerRawMessage: any bytes never panic the fulfillment consumer and never make it return an error. |
| `FuzzNewFulfillmentSiteID` | `internal/domain/shared` | FuzzNewFulfillmentSiteID: the parser accepts exactly the non-empty strings of uppercase ASCII letters and digits, an accepted value prints back as the input and re-parses to itself, and a rejection always wraps ErrInvalidFulfillme |
| `FuzzNewIdentifiers` | `internal/domain/shared` | FuzzNewIdentifiers: the order id, SKU and path id constructors accept exactly the non-empty strings and keep them byte-for-byte; NewPathIdOrDefault maps only "" to the default path. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestPropAggregatePromiseHealth` | `internal/adapters/inbound/a2a` | TestPropAggregatePromiseHealth: totals are the plain sums, the rates are count/total (0 for an empty window), the gap is the sample-weighted mean (bounded by the rows' own gaps, 0 with no samples), and the answer does not depend o |
| `TestPropAggregatePromiseHealth` | `internal/adapters/inbound/mcp` | TestPropAggregatePromiseHealth: totals are the plain sums, the rates are count/total (0 for an empty window), the gap is the sample-weighted mean (bounded by the rows' own gaps, 0 with no samples), and the answer does not depend o |
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters are valid; an empty key, one longer than 128, or any key holding a control, DEL or non-ASCII character is not. |
| `TestPropOrderLifecycleMatchesTheModel` | `internal/domain/order` | TestPropOrderLifecycleMatchesTheModel drives random sequences of every Order operation (including out-of-range line numbers) against an independent model of the line lifecycle and compares errors, line states, reservation ids, rec |
| `TestPropNewOrderNumbersItsOwnCopyOfTheLines` | `internal/domain/order` | TestPropNewOrderNumbersItsOwnCopyOfTheLines: New numbers lines 1..n by position on its own copies and never writes through to the caller's lines; the derived fulfilment class follows line count and quantity. |
| `TestPropLeadTimePromiseDate` | `internal/domain/order` | TestPropLeadTimePromiseDate: the order promise is now + the slowest lead time among Allocated/Released lines (per-path overrides win, non-positive overrides are ignored), and there is no promise when no line is allocated or releas |
| `TestPropPathSelection` | `internal/domain/order` | TestPropPathSelection: Select returns a CUSTOMER_ORDER entry point the line is eligible for that no other eligible entry point outranks; with none declaring CUSTOMER_ORDER (or a nil catalogue) it fails open to the default path; wi |
| `TestPropPlannedCapacityReadModelUpdates` | `internal/domain/order` | TestPropPlannedCapacityReadModelUpdates: replaying any sequence of events for one plan through Supersedes/ReplacementOf never un-supersedes or un-publishes a plan, never erases a site id or moves a live row back in time, SUPERSEDE |
| `TestPropPlannedCapacityValidate` | `internal/domain/order` | TestPropPlannedCapacityValidate: a window drawn valid validates, and every single-field corruption is rejected with the deterministic ErrInvalidPlannedCapacity. |
| `TestPropWindowOverlapsIsHalfOpenIntersection` | `internal/domain/order` | TestPropWindowOverlapsIsHalfOpenIntersection: Overlaps equals "the two half-open second intervals share an instant", checked by enumerating the instants. |
| `TestPropCapacityConstraints` | `internal/domain/order` | TestPropCapacityConstraints: CapacityConstraints returns exactly the PUBLISHED shortage windows at the site whose [start,end) overlaps [now, cutoff) for some promised cutoff, ordered by start then plan id, and nothing for a cancel |
| `TestPropSetPromiseGroupsProjectsTheLatestCutoff` | `internal/domain/order` | TestPropSetPromiseGroupsProjectsTheLatestCutoff: PromiseDate() is the LATEST group cutoff (ADR 0014 §3), and the aggregate stores its own copy of the groups. |
| `TestPropReleaseConfirmationStateMachine` | `internal/domain/releaseconfirmation` | TestPropReleaseConfirmationStateMachine: PENDING -> CONFIRMED | UNCONFIRMED -> CONFIRMED under any sequence of Confirm / MarkUnconfirmed / Overdue: Confirm is idempotent and keeps the first confirmation time, a late confirmation k |
| `TestPropReleaseConfirmationRejectsInvalidIdentity` | `internal/domain/releaseconfirmation` | TestPropReleaseConfirmationRejectsInvalidIdentity: NewPending and Rehydrate reject, with ErrInvalidConfirmation, an empty order id, a non-positive line, an empty work unit, a zero release time and (Rehydrate) an unknown state. |
| `TestPropCatalogueLookupLongestPrefix` | `internal/domain/processpath` | TestPropCatalogueLookupLongestPrefix: Lookup returns the definition with the LONGEST match prefix such that the lower-cased id equals the prefix or starts with prefix+"-" (case-insensitive, empty prefixes ignored), and ErrUnknownP |
| `TestPropCatalogueIsACopy` | `internal/domain/processpath` | TestPropCatalogueIsACopy: New copies its input, so mutating the caller's slice afterwards never changes what Lookup answers. |

## Not covered, and why

- Aggregates and consumers not listed above have example and BDD tests only; they are the next targets.
- Projector replay and database-backed behaviour: integration tests (testcontainers) cover them.

## Findings

- FIXED (kit): `decodeStrict` in the A2A adapter used `dec.More()`, which is false before a closing bracket, so a skill request like `{}}` was accepted; the second token must now be EOF (seed in `FuzzDecodeStrictAcceptsOnlyOneJSONValue`, and `FuzzAnswerSkillRequest`).
- Observation (not changed, contract): `handleFulfillmentEvent` (repromise consumer) returns an error for a TaskCPTMissed/PackageManifested whose `data` does not decode; `handleWithRetry` retries that deterministic poison 3 times with backoff (100ms..2s) before dead-lettering it. The outcome is still nil, so `FuzzRepromiseConsumerEventData` skips undecodable payloads (it would sleep) and asserts nil only for decodable ones.
- Observation (not changed, contract): the analytics consumer marks the CloudEvents id processed BEFORE decoding `data`, so an event whose payload cannot be decoded returns `analytics: decode data: ...` (Run logs it and moves on, no retry) and the id stays marked processed. `FuzzAnalyticsConsumer*` allow exactly that error and `cloudevents.ErrNotCloudEvent`, nothing else.
- Observation (not changed, contract): the REST `decodeJSON` decodes ONE JSON value and ignores what follows it, so a body like `{}}` or `{} garbage` is accepted (unlike the A2A `decodeStrict`). `FuzzDecodeJSONReceiveOrder` pins the current behaviour.
- Observation (no change): `PlannedCapacityWindow.Overlaps` returns true for an empty/inverted WINDOW (End<=Start) lying inside the query interval; the documented empty-interval rule is about the query. Unreachable: `Validate` rejects such windows before the read model stores them, so the property uses valid windows.
