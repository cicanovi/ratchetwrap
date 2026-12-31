# API reference

[Home](../README.md) · [Quickstart](quickstart.md) · [Tutorials](tutorials.md) · [Operator manual](manual.md) · [Architecture](architecture.md) · [Limitations](../LIMITATIONS.md) · [Support](support.md)

The SDK builds declarations for the native runtime; it does not replace native execution. Choose the smallest interface that meets your needs. You can use native actions within an SDK-authored system. This reference is organized by task, from the small transient profile to explicit control and optional advanced deployment surfaces. It is not a list of interfaces you must learn before using the framework.

For installation and a complete small runnable listing, start with [Your first workflow](../README.md#your-first-workflow). Use the [Tutorials](tutorials.md) for worked usage and the [Operator manual](manual.md) when you need to own a run, make a decision or inspect/recover work. Read the [architecture](architecture.md) to see how the layers remain part of a single execution system.

The distribution names are `ratchetwrap` and `ratchetwrap-sdk`; Python import names are `ratchetworks` and `ratchetworks_sdk`. These names are intentionally different. A native-only application does not need the SDK. Optional agent and external worker features have separate deployment prerequisites; do not install or configure them simply to run a local calculation.

## Find the right interface

| I want to… | Start here | Reference |
|---|---|---|
| Run a few trusted typed functions | `LocalReview.sequence`, `review.fragment()`, `Blueprint`, `Built.bind`, `Factory.run` | [Local review](#localreview-what-is-accepted-and-where-to-go-next) |
| Choose between two local transformations | `LocalReview.branch` | [Composition](#composition-and-explicit-review) |
| Use explicit schemas, async/configured functions or more general branching | `Step`, `Graph`, `Switch`, `Blueprint`, or native `Function` and `Workflow` | [Native authoring](#native-chart-and-driver), [Composition](#composition-and-explicit-review) |
| Revisit, repair or refuse | `Refine`, `RepeatUntil`, `Attempt`, `Fallback`, explicit native guards/events | [Feedback](#feedback-and-organization) |
| Reuse or replace part of a workflow | `Fragment.place`, `Child`, `Built.diff`; `Part` or `Station` at Editions level | [Families](#families-children-and-adaptation), [Editions](#editions) |
| Limit actions, consent requests or repeat work | Native `Policy`, `Rule`, `Budget`, `Gate` | [Authority and bounds](#policy-budgets-and-effects) |
| Size a proposed composition | `Demand`, `demand` and reviewed native `Budget` | [Estimates and identity](#reading-estimates-and-exact-identities) |
| Complete a bound simple workflow from synchronous or asynchronous code | `Factory.run` or `await factory.finish` respectively | [Deployment](#deployment-and-readback) |
| Drive approvals, schedules or supported durable continuation | Native `Runtime.start` / `resume`, `Run.advance` / `advance_batch`; SDK `Factory.start` / `open` | [Native driver](#native-chart-and-driver), [Storage](#storage-and-decisions) |
| Select eligible task work or repeat a task with evidence | `Plan`, `Task`, `Schedule`, `Return`, `Disposition` | [Scheduling](#plans-schedules-and-evidence) |
| Run declared children with collection and claim limits | `ParallelGroup`, `Member`, `Claims`; SDK `FanOut` | [Families](#families-children-and-adaptation) |
| Preview a generated or changed graph | `Registry`, `GraphBuilder`, `Generated`, `AdaptiveRegion` | [Adaptation](#families-children-and-adaptation) |
| Perform discrete durable owner visits | `Factory.managed()` and `Managed.start` / `resume` / `submit` / `decide` | [Deployment and readback](#deployment-and-readback) |
| Add an optional local agent | `Agent`, `AgentProfile`, `AgentTurn`; explicit deployment binding | [Agents](#agent-configuration-and-communication) |
| Add a reviewed worker/physical route | Infrastructure `Worker`, `Operation`, material controls, selected provider | [Advanced interfaces](#advanced-interfaces); read [Support](support.md) first |
| Look up the implementation | Matching native and SDK source paths | [Source index](#source-index) |

## Import map

Installable distribution names (`ratchetwrap` and `ratchetwrap-sdk`) differ from Python import roots (`ratchetworks`, `ratchetworks_sdk`, `ratchetworks_frames`, and `ratchetworks_guest`). Several SDK components load lazily on attribute access, and explicit-only SDK exports—including `LocalReview`, `Managed`, `RunSnapshot`, `Operator`, `Deployment`, `Specialization`, `Assembly`, `Scope`, `Cell`, `Revision`, `Refinement`, `Batch`, `Quota`, `Allowance`, `Retain`, `Trial`, `Projection`, `Structural`, and `structure`—are deliberately omitted from `from ratchetworks_sdk import *`. Importing any package or module declares types without launching subprocesses or external providers.

| Import root | Selected symbols | Primary role |
|---|---|---|
| `ratchetworks` | `Workflow`, `Function`, `Runtime`, `Run`, `RunStatus`, `RunState`, `Outcome`, `RunResult`, `CleanupStatus` | Native statecharts, execution, status, and terminal results |
| `ratchetworks` | `Policy`, `Rule`, `PolicyDecision`, `Budget`, `Gate`, `ApprovalRequest`, `ApprovalDecision`, `Requirement`, `EffectContract`, `EffectObservation`, `EffectStatus`, `Operation`, `Assessment`, `Scope` | Governance, consent, cost accounting, deployment constraints, and external effect assessment |
| `ratchetworks` | `Plan`, `Task`, `Criterion`, `WorkOrder`, `EvidenceRef`, `Judgment`, `Disposition`, `Schedule`, `OrderResult`, `Return`, `BatchStatus`, `SelectionView`, `default_selector` | Dependency task plans, prerequisite evidence, and bounded batch scheduling |
| `ratchetworks` | `Composition`, `Subworkflow`, `Region`, `ParallelGroup`, `Claims`, `Member`, `Registry`, `GraphBuilder`, `GraphSpec`, `GraphLimits`, `Component`, `Condition`, `EditPolicy` | Managed child hierarchies, bounded concurrency, and registered dynamic/adaptive regions |
| `ratchetworks` | `SQLiteStore`, `DurableRunError`, `StoreError`, `StoreBusy`, `CodecError`, `Reconciliation`, `ReconciliationReceipt`, `MISSING_RESULT`, `InspectionLimits` | Single-host SQLite persistence, cold inspection, and interrupted-effect reconciliation |
| `ratchetworks` | `Agent`, `AgentProfile`, `AgentReceipt`, `RetireSession`, `SessionIntent`, `TransportLimits`, `WireOptions`, `ChildObservation`, `observe_child` | Optional bounded local stdio ACP v1 sessions and child process observation |
| `ratchetworks_sdk` | `Step`, `Native`, `Pipeline`, `Switch`, `RepeatUntil`, `Attempt`, `Fallback`, `Graph`, `Fragment`, `Port`, `Lens`, `Blueprint`, `Built`, `Child`, `LocalReview` | Typed SDK graph authoring, structural inspection, and closed local function review |
| `ratchetworks_sdk` | `Factory`, `Managed`, `RunSnapshot`, `RunView`, `Recover`, `ApprovalGate`, `ConsentPath`, `AgentTurn`, `SessionScope`, `submit_decision` | Bound deployment lifecycle, discrete durable visits, and decision helpers |
| `ratchetworks_sdk` | `Refine`, `Consider`, `Gather`, `Deliberate`, `ReviewQueue`, `SelectOrEscalate`, `WorkQueue`, `FanOut`, `ForEach`, `ClaimSet`, `Generated`, `AdaptiveRegion`, `Assembly`, `Cell`, `Scope` | Reusable feedback loops, queues, bounded fan-out, adaptation, and scoped component lowering |
| `ratchetworks_sdk.editions` | `Demand`, `demand`, `Part`, `Station`, `Workshop`, `Series`, `BoundSeries`, `ReviewedSeries`, `ReviewPlan`, `ExecutionPlan`, `Application`, `Console` | Higher-level role replacement, closed demand algebra, batch series, and operator console recipes |

### Import disambiguation

Several short identifiers have distinct meanings across namespaces: five especially common name collisions are `Scope`, `Rule`, `Operation`, `Worker` and `Direct`. Related native and SDK classes also need not be interchangeable. Prefer explicit imports and qualified names when mixing native authority types with SDK authoring helpers.

| Name or related concept | Native / lower-level meaning | SDK / higher-level meaning |
|---|---|---|
| `Scope` | `ratchetworks.Scope` configures native deployment preferences, caps, delegation and recovery behavior | `ratchetworks_sdk.Scope` authors scoped steps, gates, agent/physical components and carrier operations |
| `Operation` | `ratchetworks.Operation` is detached metadata describing a native operation to policy/assessment code | `ratchetworks_sdk.infra.operations.Operation` describes a worker operation, claim, attempt and its material/limit contract |
| `Rule` | `ratchetworks.Rule` declares permission, prohibition or approval | `ratchetworks_sdk.editions.Rule` belongs to the higher-level pattern/parts vocabulary; not a native policy rule |
| `Worker` | `ratchetworks_sdk.infra.operations.Worker` describes an elementary worker command | `ratchetworks_sdk.editions.Worker` is a higher-level authoring interface |
| `Direct` | `ratchetworks_sdk.infra.supervision.Direct` is the experimental direct supervision route | `ratchetworks_sdk.editions.Direct` is a pattern-side part |
| Human decision | `ratchetworks.Gate` is a native decision action | `ratchetworks_sdk.ApprovalGate` and `ConsentPath` compose native gate behavior |
| Agent action | `ratchetworks.Agent` is the native action | `ratchetworks_sdk.AgentTurn` produces a composable agent fragment |
| Plans | `ratchetworks.Plan` is a native task/criteria/dependency plan | `ratchetworks_sdk.editions.ReviewPlan` and `ExecutionPlan` author specific composed roles/operations |

A familiar class name is not enough to choose the correct interface. For example, `ratchetworks.Scope` and `ratchetworks_sdk.Scope` can be used together in one project precisely because they cover different boundaries. Do not pass an SDK authoring scope as the native `Runtime(scope=...)`.

## Reading signatures

These selected callable signatures omit bound receivers, annotations and internal fields while preserving relevant argument boundaries. `*` introduces keyword-only parameters; `/` ends positional-only parameters. `async` means await the call; `rw` means `ratchetworks`. Leave sentinel defaults such as `INHERIT`, `_INHERIT` and `OMITTED` unspecified unless deliberately changing inherited behavior. Internal sentinel objects are implementation details.

Signatures are a selected lookup surface, not a generated declaration of stable exhaustive APIs. Some constructors also validate semantic combinations beyond their parameter lists. Defaults expressed as new empty mappings or immutable options are explanatory; omit the argument rather than sharing a mutable object. For a constructor or argument not shown, inspect the matching source or use Python's ordinary help facilities. Importing the native package or authoring the SDK graph does not start an agent or a worker.

Declared types are not proofs of callback purity or safe external behavior. Ordinary native and explicit SDK schemas use runtime validation which can transform values; the restricted local grammar uses strict ports. Typing coverage and Alpha compatibility remain partial.

## Native chart and driver

```text
Workflow(name, *, input_type=None, output_type=None, revision=None, state_type=None,
    callback_recovery='repeat', preferences=None)
Workflow.add(state, action, *, initial=False, action_name=None, effects=(), charges=(), resource=None,
    requirements=(), effect_contract=None, input_map=None, output_map=None, mapped_type=None,
    callback_recovery=None, approval_timeout=None, order_input_map=None)
Workflow.connect(source, target, *, on='succeeded', when=None, callback_recovery=None)
Workflow.add_terminal(state, *, outcome=Outcome.COMPLETED)
Workflow.freeze()
Workflow.to_dot()
Function(fn, input_type=None, output_type=None, timeout=INHERIT)
Function.configured(fn, *, configuration, input_type=None, output_type=None, timeout=INHERIT)
Runtime(*, max_steps=None, agent_bindings=None, policy=None, budget=None, clock=time.monotonic,
    retain_across_waits=False, store=None, deployment_revision=None, unresolved_effects='end',
    scope=None, run_preferences=None, recovery_chooser=None, composition=None, policy_view='family')
async Runtime.run(workflow, inputs=None, *, approver=None)
Runtime.start(workflow, inputs=None)
Runtime.resume(run_id, workflow)
async Run.advance(*, max_activations=None)
async Run.advance_batch(*, limit, ids=None)
Run.decide(decision)
async Run.park(*, retire=False)
Run.request_adaptation(run_id, *, adoption, request_id, port=None)
Run.withdraw_adaptation(run_id, request_id)
Run.reconcile(submission)
Run.cancel()
async Run.aclose()
Run.child_status(run_id)
Run.reconcile_child(run_id, submission)
```

### Declare and execute

- `Workflow` is a builder. Each run consumes a frozen snapshot. Order guards by priority for each source and event, with at most one unguarded fallback last. State identifiers retain their original string values across execution and restoration; the chart integration keeps its internal identifiers and values separate from application names.
- `Function` wraps a trusted callable accepting one value. `Function.configured` binds detached configuration to a two-argument callable; each invocation sees detached settings. Neither establishes that code is pure, repeatable or isolated.
- Synchronous callbacks execute inline and must return promptly. A Function timeout is cooperative for awaitable work; an inline callback cannot be forcibly stopped by that timer. Late returns are still checked against the deadline.
- `Runtime.run` is a convenience driver. If interactive approval is required but no approver is supplied, the driver ends with a blocked outcome rather than creating a resumable visit. An approver returns a matching decision, not a Boolean. Scoped durable and scheduled routes require explicit ownership.
- `Runtime.start` opens a new native run; `Runtime.resume` reopens a supported durable run with its original matching deployment. Both return an owned `Run`. Enter with `async with`.
- `advance` returns `RunStatus`, while `advance_batch` returns a `BatchStatus` with a `run` status and separate plan information. `run.status` is a property. `run.requests` can include requests from multiple family members.
- `decide` submits a matching decision; it does not drive the next activation. `park` requires a quiescent durable run; any live resources must be explicitly retired with `retire=True` before parking, and release must be confirmed. `cancel` requests cancellation. Confirm settlement and release separately.

A composed schedule binds its effective declaration, including service settings. A manifest-only native declaration keeps its own identity route. Preserve declaration order and the original deployment.

### Definition, events and context

Native state names identify actions and terminal outcomes. State and event are distinct: a state locates control, while an event describes a transition opportunity. For each source/event, ordered guards select a transition; the final unguarded edge, if any, is the fallback. Do not treat an arbitrary string returned by a function as a state or instruction.

| Action/category | Typical events (not all possible routes) |
|---|---|
| Native Function, Agent and other ordinary actions | `succeeded`, `failed`, `timed_out`, `exhausted`, `interrupted`, `not_entered` |
| Gate | `approved`, `rejected`, `expired` |
| Schedule | `selected`, `complete` |
| Return | `succeeded` into the corresponding schedule |
| Native Route | `fresh`, `resume` |

The actual frozen definition validates event compatibility and structural restrictions. In particular, a nonentry event cannot directly earn a completed terminal, and `yield_case` has a dedicated scheduled landing contract. A special control kind is not a general-purpose ordinary Function.

Native guards receive a detached `Context`. Its useful fields are `inputs`, `value`, `steps`, `evidence`, `work_order`, and `reason`. A `TransitionEvidence` carries the identifiers and observations relevant to the current transition. A guard must return an actual `bool`, not an unreviewed proposal or arbitrary truthy object. LocalReview's branch helper intentionally adapts a unary value predicate to this context.

A `Function` receives a value; a configured Function also receives its configuration. Explicit input/output mapping and schemas define the boundary with the carrier. Review mappers as trusted code and keep their declarations accurate. Mappings are synchronous, and validated types may coerce data unless the selected type contract is strict. An accepted schema is not proof that an implementation satisfies domain requirements.

### RunStatus and BatchStatus

A `RunStatus` represents current control state, not necessarily a final result.

| Field | Interpretation |
|---|---|
| `state`, `waiting` | `RunState`: `ready`, `waiting`, `closing`, `reconciling` or `ended`; `waiting` is a convenience property |
| `request`, `expired` | Current approval request, if any, and expiry indication |
| `result` | `RunResult` when available, otherwise `None` |
| `run_id`, `operation_id`, `revision`, `phase`, `evidence_refs`, `holds` | Control and evidence context for review and correlation |

`BatchStatus.run` is the run status within scheduled service. Inspect `reason`, `selected`, `serviced`, `limit`, `remaining_capacity`, `plan`, `excluded`, `allowed` and `carried_order` to distinguish progress, capacity and work selection. Service is not necessarily completed application work.

### RunResult

A frozen Pydantic result carries the application value in `output` when one is available. Its `state` is a workflow state name, unlike the control state on `RunStatus`. `Outcome` classifies the terminal result as `completed`, `failed`, `blocked`, `timed_out` or `cancelled`. There is no `result.value` field. See the [README's first workflow](../README.md#your-first-workflow) for accessing a successful result.

| Inspect | Meaning |
|---|---|
| `outcome`, `state`, `steps`, `turns`, `budget` | Terminal classification, state and accounting |
| `output`, `committed_value_id`, `values` | Returned value, committed identity and value records |
| `run_id`, `reason`, `detail`, `events`, `settlements` | Provenance and diagnosis |
| `effect_status`, `requires_reconciliation`, `cleanup_status` | Effect assessment, unresolved evidence and cleanup |
| `agent_receipts` | Negotiated sessions and end reasons within the selected scope; not proof of confinement |

Read these fields as complementary observations, not as aliases:

| Record | What to correlate |
|---|---|
| `Event` | Sequence, run ID, kind, optional operation ID, elapsed time and event data |
| `ValueRecord` | Value ID, producer operation, producer kind, parent value IDs and available content digest |
| `Settlement` | Operation ID, status, effect status, reconciliation requirement and reason |
| `AgentReceipt` | Binding/profile/session/operation identity, negotiated capabilities and stop reason |

Use correlations rather than trusting an isolated field or inferring completion from an entry marker. A record representing an intent does not establish actual entry, and a returned value does not establish a physical release. The framework may provide an output that must still be validated by application-specific acceptance criteria.

For an unhandled callback exception, `RunResult.detail` keeps the exception class name rather than the raw exception message or traceback. Inspect application-defined diagnostic values and other records for sensitive data separately.

A successful outcome alone does not prove a material effect, complete evidence or worker release. `EffectStatus` distinguishes `not_dispatched`, `unknown`, `confirmed_absent` and `confirmed_present`. `CleanupStatus` distinguishes `not_required`, `observed` and `unconfirmed`. Inspect `requires_reconciliation` separately from workflow completion.

## Policy, budgets and effects

```text
Policy(revision='policy-v1', permits=frozenset(), prohibits=frozenset(),
    approvals={}, rules=(), approval_timeout=300.0)
Rule(selector, disposition, when=None, requirement=None, approval_timeout=None, refusal_scope='global')
Budget(turns=100, dispatches=100, named={}, deadline_seconds=1800)
Gate(subject=None, timeout=INHERIT, label='owner')
EffectContract(mode='unspecified', failure_safe=False, assess=None, interruption_safe=False)
EffectObservation(status, complete=False)
```

The empty mappings shown here stand for new empty defaults.

- Native selectors are `node:name`, `action:name` and `effect:name`. Prohibitions take precedence. With explicit policy, an operation must be covered by a grant for the whole node or action, or grants covering every declared effect. An approval requirement adds consent, not a grant.
- A `Budget` bounds turns, dispatches and named charges. It is not an operating-system resource controller. Supply finite allocations suitable for the reachable work.
- `Runtime()` without an explicit budget uses 100 turns and dispatches (or `max_steps` for both), with no run deadline when no policy is supplied, and 1,800 seconds when an explicit policy is supplied. Creating `Budget()` separately defaults to 1,800 seconds.
- For deliberately reviewed long-running work, set an appropriate finite run deadline or explicitly choose `Budget(turns=..., dispatches=..., deadline_seconds=None)` to omit the run deadline. Action, approval, agent and provider limits remain separate. Do not remove safety or cleanup bounds just to run longer.
- `Gate` is a procedural decision point; its timeout does not cap the subsequent step. Policy approval lifetime is distinct: in managed family execution (including nested workflows, parallel groups, regions and an explicit `Composition`), the remaining operational consent window also caps the admitted worker timeout. `EffectContract` describes `unspecified`, `result_only` or `material` semantics; material effects require an explicit assessor, which provides trusted application evidence, not automatic external-effect verification.

### Policy and ownership records

`ratchetworks.Operation` is the native record of the proposed operation. Its fields include `run_id`, `operation_id`, `node`, `action`, `kind`, effects, charges, resource, input, prompt, profile, workflow/policy revisions, requirements and timeout; session and scheduled work-order fields are supplied where applicable. Policy conditions are trusted code operating on detached metadata. They do not become commands accepted from external participants.

The standard `Policy.evaluate(operation, control)` route determines a `PolicyDecision` whose fields distinguish allowance, reason, rule identities, required approval/timeout and refusal scope. The ordinary rule dispositions are `permit`, `prohibit` and `approval`. A local refusal is a restricted scheduled-control mechanism, not permission to continue arbitrary work after a veto. See [policy.py](../src/ratchetworks/policy.py) and the [operator guide](manual.md#control-dispatch-and-cost).

`Requirement(property, restriction, scope='channel')` declares a requirement at the applicable host or negotiated communication boundary. It is not a grant to use arbitrary tools or services. A `ratchetworks.Assessment(operation, status, output)` is distinct from a trusted callback's `EffectObservation`; evaluate what was actually observed at the appropriate boundary.

### Scopes, preferences and caps

The following selected constructors are from `ratchetworks`, not the SDK authoring scope:

```text
Preferences(*, operation_seconds=INHERIT, gate_seconds=INHERIT,
    approval_seconds=INHERIT, amendment_seconds=INHERIT)
Caps(*, operation_seconds=None, gate_seconds=None, approval_seconds=None,
    amendment_seconds=None)
Scope(*, defaults=Preferences(), caps=Caps(), bindings=..., nodes=...,
    delegated=..., decision_limit=16, actor='owner', ...)
Runtime(..., scope=None, run_preferences=None, recovery_chooser=None, ...)
```

The ellipses mark deliberately omitted advanced fields in these selected shapes, not literal argument values. Scope settings can set preferences and ceilings, binding/node-specific constraints, authorized delegation and recovery behavior. Run preference overrides require an explicit declaration of which fields are delegated; they cannot be used to silently expand the scope. Resolve the effective configuration using the reviewed native deployment. Review the [source definition](../src/ratchetworks/profile.py) before selecting advanced recovery settings. Do not weaken finite retained-session, provider or cleanup limits to sidestep a timeout. The [Support](support.md) page is the detailed time-policy and deployment prerequisite reference.

## Storage and decisions

```text
SQLiteStore(path, *, utc_error_bound=None, create=True, busy_seconds=5.0,
    inspection=InspectionLimits(), proof_bytes=4 * 1024 * 1024)
SQLiteStore.inspect(run_id)
SQLiteStore.runs(*, limit=None, cursor=None)
SQLiteStore.events(run_id, *, after=0, limit=None)
SQLiteStore.history(run_id, *, after=-1, limit=None)
SQLiteStore.inspect_plan(run_id)
SQLiteStore.plan_history(run_id, *, limit=None, cursor=None)
SQLiteStore.page(kind, run_id=None, *, limit=None, cursor=None, include_payload=False)
SQLiteStore.audit_family(root_id)
SQLiteStore.family_page(root_id, *, kind='members', limit=None, cursor=None)
SQLiteStore.family_body(root_id, key, *, max_bytes=None, metrics=None)
ApprovalRequest.approve(*, source='unspecified')
ApprovalRequest.reject(*, source='unspecified')
```

An ordinary ephemeral run uses no `SQLiteStore`. A compatible local durable runtime requires this store, appropriate local filesystem/locking/clock conditions and the original matching declaration/deployment. The store’s immediate containing directory and its lock directory must have mode exactly `0700` and be owned by the effective user. Protected regular files require mode `0600` with a single link. This is distinct from the SDK managed-batch rule, which requires owner-controlled directories without group or other write permissions and prefers `0700`. Open an existing store with `create=False`. Verify Python-linked SQLite >=3.51.3 and nonzero thread safety as described in [Support](support.md); a command-line SQLite version does not establish the linked library version. Retain the original store/locks/sidecars and avoid inspecting them through unrelated write paths. See [Support](support.md) for the linked SQLite and storage requirements; these are protected local records, not a portable continuation format. `page` supports `runs`, `events`, `history`, `plan-history` and `cases`. Confirm the current head for a cursor. For privileged reconciliation, correlate the run, operation, expected revision and independent observation. A receipt can indicate eligibility without driving the workflow or removing a resource hold.

### Request and decision identity

A native `ApprovalRequest` contains `run_id`, `request_id`, `operation_id`, `node`, `purpose`, `required_by`, subject and digest information, `expires_at` and an optional ordered digest. The decision methods verify the actual subject before constructing a matching `ApprovalDecision`. Do not turn a cached request's text or Boolean into authority for another operation.

`ApprovalRequest.approve` / `reject` construct the decision; `Run.decide(decision)` submits it to the owner without advancing. Explicitly choose the real source of the decision. SDK `submit_decision` additionally checks that the request is still pending and its relevant metadata still agrees with the captured request. The `manual`/ `automatic` source distinction describes provenance, not an exemption from subject, rule or expiry checks. An approver given to the native convenience driver must produce the matching decision, not simply return a Boolean.

A Gate's decision event selects a declared transition. Operational approval attached to another action is a distinct consent requirement. Neither is itself evidence that the action dispatched or that its result is valid.

### Read, recover and reconcile

Cold inspection means retrieving the current recorded projection without advancing the workflow. Use bounded pages for longer histories. `InspectionLimits(page_size=None, page_ceiling=1000, payload_bytes=None)` controls supported inspection bounds. Read only the records you need and leave sensitive payloads excluded unless required and authorized.

For supported owned recovery, inspect the offered choices and exact case identity rather than assuming a previous action can be repeated.

```text
Reconciliation(submission_id, run_id, operation_id, expected_revision, source, observation_ref,
    observed_at, disposition='hold', effect=None, result=MISSING_RESULT, capture_id=None,
    supersedes=(), repeat_callback=False, exact_result=False)
```

The native `Reconciliation` record carries `submission_id`, `run_id`, `operation_id`, `expected_revision`, `source`, `observation_ref`, `observed_at` and the explicitly selected disposition and evidence options. The returned `ReconciliationReceipt` carries submission identity, revision, holds and eligibility. This is not an automatic external-effect rollback or permission to repeat work.

Use `Run.reconcile(submission)` for the owning root or `Run.reconcile_child(run_id, submission)` through the owning family as supported. `Recover(owner, child_id=None)` is the SDK view of the original native recovery service; an authorized decision remains subject to native identity, evidence, authority and timing checks. A matching inspection record alone does not authorize resume.

Durable identity is a declaration/deployment contract, not an independent hash of every callable implementation. When semantics change, change `deployment_revision` and keep the original matching deployment available for existing runs. Do not attempt arbitrary migration by reusing a name or replacing stored fields. See [Durability and decisions](tutorials.md#durability-and-decisions) and the [Operating guide](manual.md).

## Composition and explicit review

These authoring interfaces live in `ratchetworks_sdk`. Use the restricted local route where it fits, then explicit Steps or native actions for richer signatures and deployment choices.

```text
Step(name, fn, input_type=None, output_type=None, *, timeout=OMITTED, configuration=OMITTED, **kwargs)
Native(name, action, *, revision='1', config=OMITTED, exits=None, needs=(), provides=(), preserves=(),
    timeout_origin='native-unknown', child_binding=None, **metadata)
Pipeline(*fragments)
Switch(predecessor, branches, *, default, via='next')
RepeatUntil(part, stop, *, via='next')
Fragment.place(prefix)
Fragment.attach(workflow, *, initial=False)
Graph()
Graph.add(fragment, initial=False)
Graph.link(source, target, *, on='succeeded', when=None, callback_recovery=None)
Graph.terminal(name, outcome=rw.Outcome.COMPLETED)
Graph.fragment(exits=None)
Graph.blueprint(name, **kwargs)
Attempt(part, *, bucket, on='failed')
Fallback(part, alternate, *, on='not_entered')
Port(name, value_type)
Lens(fn, reads=(), writes=(), revision='1')
Blueprint(name, fragment, *, input_type=None, output_type=None, revision='1', available=(),
    **workflow_kwargs)
Blueprint.expert(name, materializer, *, revision, config)
Blueprint.build(*, durable=False)
Built.native()
Built.describe()
Built.diff(other)
Built.explain(events, *, identity=None)
Built.bind(review)
Child(name, workflow, *, options=None, **kwargs)
LocalReview.sequence(*functions)
LocalReview.branch(head, guard, yes, no)
LocalReview.fragment()
```

- `Step` produces a one-action `Fragment` whose native action is a `Function`. Omit `configuration` for a unary function. Supply it for a configured callback. `Native` adapts a native action. An entire workflow belongs in a `Child` or expert root.
- A `Port` binds a field name to an exact schema. A bare field name is an untyped contract. A `Lens` declares reads, writes and a mapping revision. Static availability checks complement runtime validation.
- `Graph.fragment` checks required exits and attachments. `Pipeline` wires successive continuations. `Switch` takes ordered guard–fragment pairs and a default. `RepeatUntil` returns a loop connector. Call its `connect(graph, target, *, pretest=None)` method and supply a native bound. `Attempt` adds an explicit entry charge and failure continuation. `Fallback` connects an adverse continuation (by default `not_entered`); it is not permission to repeat an unknown effect.
- `Blueprint.build` returns a `Built`. `Built.native` checks the projection and returns the native builder or expert resolution. An expert materializer must supply a fresh `Workflow` or `Resolved`. `Built.diff` highlights declaration differences.
- `LocalReview.sequence` and `LocalReview.branch` select a closed transient grammar. A branch predicate receives the head's output value. An ordinary `Switch` guard receives the native context.

### Fragments, carrier fields and placement

A fragment exposes an entry, nodes, links, terminal declarations and open exits. The `Graph` builder collects fragments and explicit connections. `Graph.fragment` refuses an invalid graph rather than inventing a route. `Graph.blueprint(name, **kwargs)` wraps the completed authoring graph in a Blueprint. `Pipeline` is convenient for a sequence of compatible continuations; it is not the only supported shape.

A named `Port` describes a field and its exact schema; a bare field name is a separate untyped contract. `Lens` describes a trusted mapping's read/write declarations and revision. You choose these contracts when a composite carrier needs fields or mapped values beyond simple unary transformations. Static availability checks complement, and do not replace, runtime validation and semantic assessment.

A `Fragment.place(prefix)` gives repeated occurrences distinct structural paths. Native projected state identities for nested placements need not be literal joined path strings; use `Built.describe()` to inspect the actual path-to-state relation. Names and placement distinguish instances, but do not manufacture independent copies of exclusive resources, shared grants or literal child identity. For physical work with a bound workspace, use the corresponding structural placement rules; don't simply rename a claim. See [architecture: composability](architecture.md#composability-reuse-behavior-without-multiplying-authority).

### LocalReview: what is accepted, and where to go next

The review route intentionally refuses many legitimate Python callables. It selects distinct, uniquely named ordinary Python functions with identifier names and actual runtime-evaluated input/return annotations. Each accepts exactly one positional parameter; no defaults, keyword-only parameters, variadic arguments, closures, custom function attributes, lambdas, generators or coroutines are allowed. The admitted types are `bool`, `int`, `str`, `bytes` and recursively parameterized built-in `list[...]`. LocalReview uses strict ports. String or postponed annotations, `float`, dictionaries, tuples, unions and Pydantic models do not fit this grammar. Use explicit `Step` with appropriate schemas or native `Function` instead of weakening review. Trusted Python and dependencies still have the process's privileges.

`LocalReview.branch(head, guard, yes, no)` requires the guard to consume the head's output and produce Boolean, both choices to consume that same head output, and both choices to return the same type. For already-defined matching functions, the direct binding form is:

```python
review = LocalReview.sequence(first, second)
product = Blueprint("name", review.fragment()).build()
factory = product.bind(review)
```

Here `first` and `second` represent your defined matching functions. `review.fragment()` constructs the exact selection with its explicit completed `done` terminal. `Built.bind(review)` independently checks permitted stages, function identities, ports, edges, terminal and options. For a simple sequence, `Pipeline(first, second)` is the equivalent convenient authoring form. The review creates permits only for selected nodes and finite turns/dispatches sufficient for the grammar, with no run-wide deadline; native action limits still apply. It is transient, not durable or externally isolated.

| My function or declaration needs… | Use |
|---|---|
| A finite sequence of distinct named synchronous unary functions with concrete supported ports | `LocalReview.sequence` plus its direct reviewed fragment |
| A local head/guard/two-choice grammar with matching types | `LocalReview.branch` |
| `float`, dictionaries, unions, richer application schemas or Pydantic models | Explicit `Step` with appropriate schemas or native `Function` |
| Async or configured callback behavior | Explicit `Step`/`Function.configured` with the supported calling contract |
| A dependency, owner decision, durable state or broader graph beyond the closed transient grammar | Explicit composition and independently reviewed native runtime binding |

The errors `use actual concrete local types or explicit typed Step` and `expected named unary local function without captures or options` indicate that a function does not meet the deliberately small local-review grammar, not that Python cannot express that work. Don't evaluate arbitrary postponed annotations or weaken closure checks to bypass review. Instead use the richer explicit route, which validates according to its own declared contract. The shortest local reviewed profile trusts the actual chosen functions and dependencies; it is not a security sandbox.

### Declaration is not authorization

`Blueprint` is a declaration; `Built` is the resulting product and identity. `Built.describe()` describes the product; `Built.diff(other)` compares declarations; `Built.native()` exposes the native route. To deploy explicitly, choose a reviewed product identity and matching Runtime. Do not treat a freshly computed identity as automatic approval. For durable use build with `durable=True` and preserve the original reviewed deployment revision. A `Child` accepts a whole workflow or supported product; `Native` adapts a native action, not an arbitrary entire workflow disguised as a leaf. `Blueprint.expert` is a deliberate escape hatch when a trusted caller needs to materialize a native root; it may reduce structural diff visibility. Use explicit review rather than assuming a projected shape is permission.

## Deployment and readback

```text
Factory(product, runtime, *, reviewed)
Factory.bind(blueprint, runtime, *, reviewed)
Factory.run(inputs=None)
async Factory.finish(inputs=None)
Factory.start(inputs=None)
Factory.open(run_id)
Factory.inspect(run_id)
Factory.audit(run_id)
Factory.family(root, *, products=())
Factory.describe()
Factory.diff(proposed)
Factory.managed()
ApprovalGate(name, *, subject=None, label='owner', timeout=_INHERIT, **options)
ConsentPath(gate, approved, *, rejected=None, terminal=None)
AgentTurn(name, binding, prompt, input_type=None, output_type=str, *, timeout=_INHERIT, session=None,
    last_use=False, **options)
SessionScope(binding, key)
SessionScope.turn(name, prompt, input_type=None, output_type=str, *, last_use, **options)
SessionScope.retire(name, *, value_type=None, timeout=_INHERIT, **options)
SessionScope.plan(fragment)
submit_decision(run, request, *, approve, source)
Managed.inspect(root)
Managed.open(root)
async Managed.invoke(root, *, new, initial, validate, check_request,
    decision=None, cancel=False, limit=None)
async Managed.start(value, *, on_start=None, validate=None, limit=None)
async Managed.resume(root, *, validate=None, limit=None)
async Managed.cancel(root)
async Managed.submit(root, request, *, approve, source)
async Managed.decide(root, request, *, approve, source, validate=None, limit=None)
```

`Factory(product, runtime, reviewed=expected)` binds an already built product. `Factory.bind` takes the blueprint instead and builds for the runtime's durability. `Built.bind` accepts the restricted local review.

### Choosing the right lifecycle call

| Call | Returns / does | When to use it |
|---|---|---|
| `Factory.run` | `RunResult`, synchronous wrapper | Bound simple terminal-only deployment, no active event loop |
| `await Factory.finish` | `RunResult` | The same profile inside async code |
| `Factory.start`, `Factory.open` | Owned native `Run` | Explicit lifecycle; `open` reopens supported durable runs |
| `Factory.inspect`, `audit`, `family` | Cold projection, quiet-prefix check, linked-family relation | Review durable records; not authority to continue |
| `Factory.managed` | `Managed` | Discrete durable visits, not ephemeral or retained sessions |
| `await Managed.start`, `resume` | `RunSnapshot` | Opens, drives and parks a nonterminal visit |
| `await Managed.submit` | `RunSnapshot` | Records matching decision and parks without driving |
| `await Managed.decide` | `RunSnapshot` | Records matching decision and drives a visit, parks if nonterminal |
| `await Managed.cancel` | `RunSnapshot` | Requests cancellation and drives the visit to observe it |

`submit_decision` requires a current native request, a Boolean and `manual` or `automatic` provenance. It does not advance. Inspect all requests and preserve effect/custody holds. Managed does not replace native `Run` ownership for retained sessions.

For a longer owned visit, use `async with factory.start(...) as run` or `async with factory.open(run_id) as run`. Use explicit advancement, decisions and parking rather than assuming a terminal result. `Factory.start` and `open` do not return an SDK-specific engine; they return the owned native Run. The native `Runtime.start` and `resume` have the corresponding explicit lifecycle. Ineligible convenience profiles fail rather than pretending a terminal-only call can service interactive or retained work.

`RunSnapshot` from a managed visit includes `root`, `status`, `requests`, `budget` and the value snapshot. A snapshot may describe waiting or ready work; check the actual `RunStatus.state` and optional result. `Managed.invoke` is the advanced file/application-adapter route with explicit start, validation, request and visit controls. An invalid managed file-adapter start can leave its selected directory reserved; do not delete or reuse an ambiguous record merely to retry. See [troubleshooting](troubleshooting.md) for the supported owner response.

`Built.family(store, root, *, deployment_revision, products=())` and `Factory.family` relate linked durable execution to reviewed declarations. An inspection/audit view is not authority to resume, clear a hold or replay a child. Retain matching identities and observe actual effects and release.

## Feedback and organization

```text
Consider(evaluate, *, retain=None, eligible=None, on_ineligible=None)
Refine(propose, check, *, assess=None, consider=None, repair=None, again=None, charge=None,
    resume='propose', on_exhausted=None, on_failed=None)
Gather(contributors, *, mode, combine=None, name=None, **options)
Deliberate(contributors, *, mode, assess, next_round, again, charge, group=None, combine=None,
    on_exhausted=None)
ReviewQueue(subjects, *, granularity, **gate_options)
SelectOrEscalate(select, review, *, when)
WorkQueue(name, plan, workers, *, scope, selection_grant, settle, landing='direct',
    return_name='returned', yields=(), configuration=None, schedule_metadata=None, **options)
FanOut(name, members, *, capacity=2, profiles=None, keyed=False, metadata=None, **options)
ForEach(keys, *, mode, on_empty, item=None, queue=None, generated=None, name=None, options=None)
Generated(registry, builder, input_type, output_type)
Generated.preview(proposal)
Generated.fragment(name, *, options=None, **metadata)
AdaptiveRegion.declare(registry, spec, edits, *, timing='none', checkpoints=(), port='resume')
AdaptiveRegion.after(registry, spec, edits, *, source, target, port='resume')
AdaptiveRegion.preview(proposal, *, port=None)
Scope(state, revision, subject=None, timeout=None)
Scope.physical(name, perform, *, workspace, subject, visit, charge, timeout, result_key=None,
    released_refusal=None, decline=None)
```

Give a repair entry an explicit named charge and route exhaustion. `Refine` and `Deliberate` can express bounded revision; `ForEach` distinguishes modes instead of implying parallel work. `WorkQueue` and `FanOut` are SDK authoring routes into native scheduling and composition, not independent enforcement engines. `Gather` distinguishes serial work from a native group with capacity. `ReviewQueue` keeps rejection and expiry exits distinct. A `Generated` preview resolves a proposal. An `AdaptiveRegion` checks edits against a declared envelope. Neither preview changes live state.

Use `ratchetworks_sdk.Scope` for component authoring and `ratchetworks.Scope` for native deployment constraints. They have different purposes. `Scope.physical` on the SDK requires a dictionary carrier and matching workspace placement. Without `result_key` the async callback returns the whole dictionary. With a result key the blocking callback receives `packet` and keyword `stop`, returns after release and fills a fresh slot. Only a specifically declared released refusal can use the refusal handler. Preserve cancellation and custody failures.

## Plans, schedules and evidence

Dependency planning is separate from statechart authoring, but it executes through the same native authority. These selected constructors and records are from `ratchetworks`.

```text
Criterion(id, version)
Task(id, *, route, scope, criteria, payload=None, prerequisites=(), priority=0,
    occurrence_limit=1, attempt_limit=1, task_limit=None, cohort_limit=1)
Plan(instance, revision, tasks, *, required, binding_order=(), binding_rules=(),
    information_sources=(), history_rules=(), current_rules=None)
Schedule(plan, selection_grant, routes, scope, settle, selector=default_selector,
    completion=None, limits=ReferenceLimits(), grant_supervision=None,
    allow_exact_history=False, decision_sources=(), facts=None,
    rich_decisions=False, refusal_limit=8)
Schedule.configured(*args, configuration, **kwargs)
Return()
EvidenceRef(task_id, order_id, value_id, settlement_id)
Judgment(criterion, satisfied, value_id, settlement_id, reason)
Disposition(kind, reason, result=None, judgments=(), basis_local=False,
    retain_prior=False, retain_cohort=False, withdraw_refs=())
OrderResult(order, value, value_id, settlement_id, event, evidence=None)
```

A `Task` declares prerequisite IDs, the worker route, applicable criteria, selection priority and bounds. A `Plan` names its instance/revision, tasks and required work. A Schedule maps eligible selections to declared routes via its native `selected` transition; `Return` concludes a selected route back to the schedule. The `settle` callback receives an `OrderResult` and produces the applicable trusted `Disposition`, not a raw Boolean or unrelated data value. The accepted dispositions are `accepted`, `blocked` and `deferred`.

| Record or rule | Role |
|---|---|
| `WorkOrder` | Identity of the selected occurrence/attempt; task, plan identity and prerequisite/evidence references |
| `SelectionView` | Detached eligible choices and relevant bounded observations, limits and accounting |
| `EvidenceRef` | Exact task/order/value/settlement correlation, not a substitute for the recorded evidence |
| `Judgment` | Criterion version, applicable satisfaction assessment, observed value/settlement references and reason |
| `ReferenceLimits` | Bounds on information/decision/history references and relevant observation sizes |
| `BindingRule`, `CurrentRule`, `HistoryRule` | Declared restrictions on reference sources and applicability |

Selectors may use supported proposal types:

```text
SelectProposal(task_id, information=(), extra_inputs=())
RepeatProposal(task_id, reason, information=(), extra_inputs=())
RebaseProposal(task_id, reason, extra_inputs, information=())
CompleteProposal()
AbstainProposal(reason='selector_abstained')
```

The native scheduler checks proposals against eligibility, applicable evidence and remaining allowances. A selection request is not a new grant. A completion proposal is not proof that required work is satisfied. A plan amendment or newly reachable task can consume a previous bound; it cannot automatically authorize more work.

One definition can contain one Schedule, with declared `selected` routes and a `complete` route. Child definitions may own their own plans. For scheduled work use an owned run, not the terminal convenience driver. `await run.advance_batch(limit=..., ids=...)` services a bounded selection/visit and returns `BatchStatus`. Inspect its separate selected/serviced counts, remaining capacity, plan and reason; service is not necessarily successful acceptance. The SDK's `WorkQueue`, `Series` and `ReviewPlan` author scheduling routes rather than introducing another scheduler.

See [Scheduling and evidence](architecture.md#scheduling-is-about-eligible-work-not-one-global-chart), [Native driver](#native-chart-and-driver), and the [Operator manual](manual.md) for ownership and recovery.

## Families, children and adaptation

Use a child when a larger unit needs its own chart. Use a bounded group when independently declared children can run together. Use generated or adaptive regions when the definition itself can legitimately vary within predeclared bounds. These are native structural mechanisms; SDK composition can lower into them.

```text
Subworkflow(workflow, *, grant=None, policy=None, timeout=1800, view='family',
    bindings=None, max_bytes=4194304)
Subworkflow.generated(registry, builder, input_type, output_type, *, grant=None,
    policy=None, timeout=1800, view='family', bindings=None, max_bytes=4194304)
Claims(reads=(), writes=(), aliases=())
Member(key, child, claims, grant=None, input_map=None)
ParallelGroup(members, *, capacity=2, reducer=list, input_type=None, output_type=list,
    timeout=1800, max_bytes=4194304, revision='join-v1')
Region(initial, registry, *, builder, edits, trigger=None, adoption='automatic',
    max_revisions=8, grant=None, policy=None, timeout=1800, max_bytes=4194304,
    view='family', bindings=None, mandatory=False)
Composition(capacity=8, max_depth=12, max_members=64, max_proposals=64,
    max_bytes=4194304, max_invocations=4096, resident_capacity=64,
    adoption_seconds=300, adoption_cap=None)
```

Native children participate in the original applicable family authority. Review their grants, declared effects, bindings, claims and limits. A nested policy cannot authorize what the enclosing deployment does not grant. A child and its parent do not each acquire a new independently unlimited allocation. Group capacity and claims constrain the declared members; they are not operating-system resource quotas or a universal cleanup proof.

### Bounded graphs and regions

A graph proposal can select registered component symbols, schemas, guards and valid configuration. It cannot run arbitrary code or grant itself authority by supplying a new name. These are selected native interfaces:

```text
GraphBuilder(name, initial, schema, *, limits=...)
GraphBuilder.node(name, component, config=None)
GraphBuilder.terminal(name, outcome='completed')
GraphBuilder.edge(source, target, on='succeeded', *, guard=None, parameter=None)
GraphBuilder.freeze()
GraphSpec.from_data(proposal, *, limits=...)
Registry(deployment, *, components, schemas, guards=None, bindings=(), limits=...)
Registry.build(builder, value, **options)
Registry.resolve(spec, *, timing='none', checkpoints=(), port='resume')
Registry.restore(manifest, digest)
Component(action, revision, *, config_type=None, export=True, replaceable=True, **metadata)
Condition(fn, revision, parameter_type=None)
EditPolicy(mode='frozen', choices=..., editable=..., vocabulary=..., protected=())
Checkpoint(ordinal, port='resume', source=None, target=None)
```

Omit the advanced default arguments represented by ellipses. `GraphLimits` bounds proposal and manifest size, graph nodes/edges/fanout, references, depth and expansion. `GraphSpec` is bounded data; `Registry` resolves that data through trusted registered implementation. A `Resolved` declaration retains definition, manifest/digest, timing and arrival/checkpoint metadata. A live region also requires explicit edit and adoption constraints; previewing a definition is not live approval.

`Run.request_adaptation(run_id, *, adoption, request_id, port=None)` belongs to the owning runtime's adaptation route; the selected changes still require that the native state and applicable protected conditions allow them. Use `Generated` and `AdaptiveRegion` for SDK declaration/preview helpers. Replacing a proposed design before binding is a distinct operation from adopting a change while a run exists. Neither should erase pending resource/effect obligations.

Relevant native source definitions are [composition.py](../src/ratchetworks/composition.py) and [topology.py](../src/ratchetworks/topology.py); SDK helpers are indexed below.

## Editions

These selected higher-level authoring interfaces live in `ratchetworks_sdk.editions`. You do not need them to begin; choose them when a collection of parts, roles, estimates or refinement paths makes them useful.

```text
Demand(turns, dispatches, named=None, /, *, decisions=0, capacity=1,
    bytes=0, seconds=0.0, bindings=(), **charges)
Demand.open(*reasons)
Demand.then(other)
Demand.either(other)
Demand.beside(other)
Demand.times(n)
Demand.describe()
Demand.excess(ceilings)
Demand.budget(*, deadline=None)
demand(definition, /, *, scope=None, limits=None)
Part.parts()
Part.describe()
Part.at(path)
Part.replacing(path, value)
Part.changes(other)
Station(work, *, initial=None, prerequisite=None, inspect=None, evaluate=None,
    finish=None, issue=None, fallback=None, allowance=None, quota=None,
    change=None, again=None)
Station.lower(scope)
Station.demand(scope, /, *, limits=None)
Series(keys, *, scope, criterion, settle, mode, name='queue', returned='settle', plan=('batch', '1'))
Series.over(worker, /)
Series.reviewed(name, start, validate, *, scope, criterion, limits, attempts, owner, horizon, modes,
    capacity=1, deadline=None, mode='serial')
ReviewPlan.from_offers(eligible, validate, gate, label, timeout, revision, *, statuses)
ReviewPlan.serial(name, keys, child, *, route, start, scope, criterion, bindings, timeout, max_bytes)
ReviewPlan.independent(name, keys, child, *, route, start, scope, criterion, bindings, timeout,
    max_bytes)
ExecutionPlan(private, parent, claim, subject, visit, site, perform, *, refusal=None, decline=None,
    probe=None, check=None)
Application.of(specialize, *, initial, validate, check_request, report)
Application.of_series(series, specialize)
Application.install(namespace, validate, design, runtime, extend=None, render=None, *, workspace=False)
Console(recipe, root, show, options, *, order=None, starts, preview=None, verbs=(), plans=None,
    reserved=(), qualify=None)
```

`Station(work, inspect=validate)` can accept a nested role. Supply `change` and `again` together for refinement. `lower` yields a `Cell` or `Refinement`. `Part.replacing` returns a new design. Compare using `changes` before redeployment. `Demand.then`, `either`, `beside` and `times` combine estimates under different scheduling assumptions. `Application.install` constructs a deployment recipe, separate from the package installer.

| Interface | What it organizes |
|---|---|
| `ratchetworks_sdk.Scope` | A typed authoring carrier, configuration and scoped operations |
| `Cell.of(scope, *, work, ...)` | A unit of work, optional initialization/prerequisite, inspection, evaluation, finish and allowance/quota |
| `Refinement.of(cell, *, change, again)` | A cell plus bounded revision behavior, lowering to checked composition |
| `Assembly.sequence(state, **roles)` | Explicit named roles composed in sequence |
| `Part` | Inspectable and replaceable nested design parts |
| `Station` | Higher-level composition of lowerable role parts, with optional refinement |
| `Series` / `ReviewPlan` | Declared scheduling and review routes over work |
| `Demand` | Proposed work and resource bounds, not authority |
| `Application` / `Console` | Author-owned application and operator-facing integration surfaces |

Use a matching authoring scope for lowerable units. Review actual outputs of `lower`/composition, the complete native declaration, the estimated and authored grants and the reviewed deployment identity. If a higher-level helper cannot express a particular contract, use an explicit graph or native definition instead of making a misleading declaration. These APIs are evolving; they do not need to be adopted wholesale.

## Agent configuration and communication

The optional local ACP profile starts a compatible trusted local stdio peer when the runtime admits an agent operation. It is a bounded v1 protocol subset, not a hosted-agent account installer. These selected constructors and fields are from `ratchetworks`:

```text
Agent(binding, prompt, input_type=None, output_type=str, timeout=INHERIT,
    session=None, last_use=False)
AgentProfile(id, command, cwd, trusted_local=False, session_scope='operation',
    transport=None, communication=None)
RetireSession(binding, session, *, value_type=None, timeout=60.0)
Runtime(..., agent_bindings=None, retain_across_waits=False, scope=None, ...)
TransportLimits(response_chars=1000000, response_bytes=4000000, require_nonblank=False,
    startup_seconds=120.0, lease_seconds=1800.0, idle_seconds=None, poll_seconds=1.0,
    retain_across_waits=True, spawn_join_seconds=2.0, cancel_seconds=2.0, close_seconds=2.0,
    terminate_seconds=2.0, kill_seconds=2.0, environment_keys=(), environment_revision='empty',
    diagnostic_bytes=0)
```

The `Agent` action names a binding and describes the prompt, input/output contract and relevant session use. The reviewed deployment supplies `AgentProfile` by that binding name through `Runtime(agent_bindings=...)`. The profile specifies literal command arguments, working directory, trust and session scope. `trusted_local` defaults to false: the caller must explicitly acknowledge applicable local trust rather than accidentally starting an unreviewed executable. A prompt callback is trusted code, and a prompt is information, not authority.

The SDK's `AgentTurn` supplies a composable fragment for the same native action. It does not bundle an agent harness or credentials. For retained sessions use the explicit applicable runtime ownership/lease configuration, and observe retirement/release. Unscoped retained sessions require a finite run deadline; reviewed scoped transport still needs finite lease and cleanup limits. Durable local continuation is not a promise of retained external-session migration.

| Optional interface | Purpose |
|---|---|
| `TransportLimits` | Bounded reply, startup, lease, idle/poll and cleanup settings; explicit native scope is required when supplying transport settings |
| `WireOptions` | Reviewed v1 configuration, projections, capability bounds, refusal/presentation behavior |
| `Communication` | Declares allowed content, protocol selection/bounds and optional stores/producers/roles |
| `Block.text(value)`, `Block.image(value, mime_type='image/png')`, `Block.audio(value, mime_type='audio/wav')` | Construct declared content blocks where the peer/profile supports those kinds |
| `Block.resource(uri, value, mime_type='text/plain')`, `Block.link(uri, name, mime_type=None)`, `Packet(parts)` | Explicit bounded resource/link/packet content; not arbitrary external fetch authority |
| `ArtifactStore(root, store_id)`, `ArtifactRef` | Role/recipient/producer-bound declared artifacts with checked identities and read limits |
| `SessionScope`, `RetireSession` | Explicit retained-use/retirement planning and actual native ownership |
| `AgentReceipt` | Observed negotiated fields and stop reason for the admitted scope, not proof of confinement |

Use the [Support](support.md) limits, [Privacy](../PRIVACY.md) and [Agent communication guide](tutorials.md#agent-communication) before configuring a peer. No implicit network, model account or arbitrary tool permission is supplied. The ACP peer's tools and MCP connections are part of that external harness. Neither a response nor a request for another operation is independent authorization. A late reply outside the valid adoption window cannot create consent or a valid result; the actual receipt and cleanup observations remain distinct.

## Advanced interfaces

The elementary worker route is for trusted commands. Advanced `Direct`, `Podman` and `Mounted` physical routes are experimental for trusted workloads only, not universal isolation or guaranteed interrupted-process cleanup. Review [Support](support.md#choose-an-execution-route) before choosing a provider.

| Module | Look for |
|---|---|
| `ratchetworks_sdk.infra.operations` and `ratchetworks_sdk.bridge` | `Worker`, `Operation.issue`, `Operation.evidence`, `bind` and `correlate` |
| `ratchetworks_sdk.infra.material` | `Inventory`, `Workspace`, `Artifacts`, `Attempts`, `Evidence` and `Derivatives` |
| `ratchetworks_sdk.infra.supervision`, `.podman`, `.mounted`, `.facility` | `Direct`, `Podman`, `Mounted`, `MountProfile` and `Facility` |
| `ratchetworks_sdk.infra.peer` | `LocalPeer` for an application-provided trusted handler |

See [Support](support.md) for the four distinct execution envelopes and their evidence boundaries. An Editions name such as `Worker` or `Direct` can denote a different abstraction from the infrastructure class with the same short name. Import from the intended module.

### Runtime and typing aliases

`ratchetworks_frames` and `ratchetworks_guest` ship with the SDK; they alias the same `FrameSet` and `Edits` objects as `ratchetworks_sdk.infra.frames` and `ratchetworks_sdk.infra.guest` respectively. Their `start(argv)` entries are advanced trusted worker entry points, not a general CLI installer.

Typing is partial. The native package has no `py.typed` marker. The SDK includes `py.typed`, an Editions stub and `ratchetworks_frames.pyi` and `ratchetworks_guest.pyi`. This is not a declaration of complete type-checker coverage; current code and the documented support scope remain authoritative.

## Source index

The table indexes the matching full framework source tree. Native source links resolve inside the native source distribution. SDK paths are written in full as plain code paths: these are available in the complete framework source tree, not in the standalone native source distribution. In the SDK source distribution they are relative to its root after removing `packages/ratchetwrap-sdk/`. Wheels contain no complete documentation/source tree. Modules whose names begin with an underscore are indexed for tracing behavior, not as a promise of supported direct imports.

| Responsibility | Source path in full framework tree |
|---|---|
| Native `Workflow` builder, `Definition`, and ordered guards | [`src/ratchetworks/workflow.py`](../src/ratchetworks/workflow.py) |
| Native `Runtime` and owned `Run` lifecycle | [`src/ratchetworks/runtime.py`](../src/ratchetworks/runtime.py) |
| `Outcome`, `CleanupStatus`, `AgentReceipt`, and `RunResult` | [`src/ratchetworks/outcomes.py`](../src/ratchetworks/outcomes.py) |
| `Policy`, `Rule`, and selector evaluation | [`src/ratchetworks/policy.py`](../src/ratchetworks/policy.py) |
| `Budget` and turn/dispatch/named ledger | [`src/ratchetworks/budget.py`](../src/ratchetworks/budget.py) |
| `ApprovalRequest` and `ApprovalDecision` | [`src/ratchetworks/approval.py`](../src/ratchetworks/approval.py) |
| `EffectContract`, `EffectObservation`, and `Operation` view | [`src/ratchetworks/contracts.py`](../src/ratchetworks/contracts.py) |
| Native `Function`, `Gate`, `Agent`, and `Schedule` nodes | [`src/ratchetworks/nodes/function.py`](../src/ratchetworks/nodes/function.py) · [`gate.py`](../src/ratchetworks/nodes/gate.py) · [`agent.py`](../src/ratchetworks/nodes/agent.py) · [`schedule.py`](../src/ratchetworks/nodes/schedule.py) |
| Deployment `Scope`, `Preferences`, and `Caps` | [`src/ratchetworks/profile.py`](../src/ratchetworks/profile.py) |
| `SQLiteStore` durability, manifests, and cold paging | [`src/ratchetworks/_durable.py`](../src/ratchetworks/_durable.py) · [`_store.py`](../src/ratchetworks/_store.py) |
| `Reconciliation` and interrupted-effect receipts | [`src/ratchetworks/_reconcile.py`](../src/ratchetworks/_reconcile.py) |
| Dependency `Plan`, `Task`, `Criterion`, and `SelectionView` | [`src/ratchetworks/plan.py`](../src/ratchetworks/plan.py) |
| `Subworkflow`, `Region`, and `ParallelGroup` composition | [`src/ratchetworks/composition.py`](../src/ratchetworks/composition.py) |
| `Registry`, `GraphBuilder`, `GraphSpec`, and `EditPolicy` | [`src/ratchetworks/topology.py`](../src/ratchetworks/topology.py) |
| Local stdio ACP v1 integration | [`src/ratchetworks/integrations/_acp_v1.py`](../src/ratchetworks/integrations/_acp_v1.py) |
| SDK root exports and lazy component table | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/__init__.py` |
| SDK `Step`, `Graph`, `Fragment`, `Pipeline`, `Switch`, `RepeatUntil` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/kernel/graph.py` |
| SDK `Blueprint`, `Built`, and `Child` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/kernel/build.py` |
| Closed in-process `LocalReview` grammar | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/local_review.py` |
| `Factory`, `ApprovalGate`, `ConsentPath`, `AgentTurn`, `submit_decision` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/lifecycle.py` |
| `Managed` visits, `RunSnapshot`, `Deployment`, and `Operator` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/managed.py` |
| `Refine`, `Gather`, `Deliberate`, and `ReviewQueue` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/recipes.py` |
| `WorkQueue`, `FanOut`, `Generated`, and `AdaptiveRegion` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/organization.py` |
| `Assembly`, `Cell`, `Refinement`, and SDK `Scope` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/components/systems.py` |
| Editions `Demand`, `Part`, `Station`, `Series`, and `Application` | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/editions/_demand.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/editions/_parts.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/editions/_station.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/editions/_systems.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/editions/_apps.py` |
| Material workspaces, elementary `Worker`, and supervision adapters | `packages/ratchetwrap-sdk/src/ratchetworks_sdk/infra/material.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/infra/operations.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/infra/supervision.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/infra/podman.py` · `packages/ratchetwrap-sdk/src/ratchetworks_sdk/infra/mounted.py` |

## Reading estimates and exact identities

These details matter when sizing scheduled workloads or integrating advanced deployment interfaces, not for a first local workflow.

Read `Demand` as a proposed upper bound for the declared plan. Keep named keys in order, including zeroes. The `pricing_v1` record retains reserved and coupled child keys, grant terms and rank constraints for repricing together. Review capacity, binding choices, operation limits and other costs separately. Even with a closed estimate, named exhaustion can block progress. A bound guarantees neither service nor completion.

A Series or a schedule with selection, variable headroom or idle service can have open demand. In that case `budget()` refuses. Choose a finite authored budget after reviewing the reachable paths. An authored budget for a schedule might be supplied as `Runtime(budget=Budget(turns=12, dispatches=4))`, with `Budget` imported from `ratchetworks`; the appropriate values depend on the declared plan. Account for scheduling turns as well as work, retries, children, nonproductive service and named charges. A plan declared with zero selections and required work can have a zero bound. An amendment removing the requirements changes the problem and can exhaust that grant. An estimate confers no amendment or resume authority.

When using the advanced archive import surface, `ratchetworks_sdk.installation.from_archive(destination, pinned, *, runtime, material=(), **spec)` expects distinct valid role iterables of names or rows for runtime and material. Avoid bare strings, bytes or mappings as collections. Verify the role assignment independently and preserve the capsule pin. Mapping keys compare by exact text and order. Repeated observations of values must retain their object identity.

Comparable managed input carries an ordered UTF-8 JSON commitment under `ordered-json-v2`. Nested key order and exact scalar types matter (for example, `1` vs. `1.0`, and `-0.0` vs. `+0.0`). The outer control record keeps its canonical encoding. A type that might transform the input can have an unavailable commitment. A complete exact claim with matching native schema and untouched state is then necessary for repair. A mismatch always refuses. Do not reconstruct an unpinned start from a legacy or incomplete digest.
