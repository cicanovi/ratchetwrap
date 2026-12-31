# Operator manual

[Home](../README.md) · [Quickstart](quickstart.md) · [Tutorials](tutorials.md) · [API reference](api.md) · [Limitations](../LIMITATIONS.md) · [Support](support.md)

Use this guide when you are turning a workflow into something you or another operator will run repeatedly. The right amount of control depends on what the work can affect. A calculation, a waiting decision and an interrupted external write do not require the same operating procedure.

## Choose the simplest useful starting point

| You need to… | Start with | Add further controls when… |
|---|---|---|
| Compose trusted Python calculations | A local SDK sequence or branch, reviewed and bound in process | You need richer schemas, explicit policy or native chart behavior |
| Express a nontrivial decision or loop | A native workflow or declarative SDK fragment | You need another person's decision, a persistent run or a resource limit |
| Pause and return to a run | An owned durable run; use managed visits for compatible work | You need to reconcile external effects or retain live resources |
| Ask an agent to perform a step | An explicit local ACP binding and narrow action permission | Session retention, tool access or material effects require separate controls |
| Make an externally observable change | A governed operation, effect contract and trusted assessment | An application-owned provider or a qualified worker envelope is needed |

You do not need an agent, a database, a worker provider or a managed application to use RatchetWrap. The local workflow is a complete starting point, not a preliminary deployment ceremony. See the [first workflow](../README.md#your-first-workflow) and the [usage guide](tutorials.md).

**In this manual:** [Design](#design-a-step) · [Build and bind](#build-review-and-bind) · [Drive and inspect](#drive-the-run) · [Permission and budgets](#control-dispatch-and-cost) · [Decisions](#decisions) · [Durability](#protect-durable-work) · [Agents](#connect-an-agent-deliberately) · [External operations](#track-material-and-release) · [Recovery](#decisions-and-recovery) · [Managed batches](#starting-and-revisiting-a-batch)

## Design a step

Start with a named, synchronous function with one annotated input and an annotated return. The local SDK review is intentionally narrow, so a small computation does not need a separately constructed policy. The local review accepts the concrete types `bool`, `int`, `str`, `bytes` and `list` of these, recursively. Use ordinary evaluated annotations. Keep function names unique. The shorthand rejects closures, custom function attributes, defaults, variadic arguments, generators, coroutines, lambdas and string annotations.

`LocalReview.sequence` checks the exact functions, ports and graph shape. `LocalReview.branch` also checks a Boolean guard and agreement between the alternatives. The local profile permits its selected nodes and budgets the simple path. Python code and everything it calls still run with host privileges.

For floats, dictionaries, optional values, models or async functions, use `Step` with explicit `input_type` and `output_type` or a native `Function`. A native chart obtained with `blueprint.build().native()` can run with your own reviewed `Runtime`; the restricted `LocalReview` route is not required. Pydantic validation can coerce values under its normal rules. Choose strict schemas when coercion would be unsafe; the narrow LocalReview route instead uses strict concrete ports. With explicit configuration the callback receives the value and a detached configuration. Leave the timeout argument out to inherit the default. A synchronous callback runs inline: a runtime deadline is not a way to forcibly interrupt blocked Python code. Write bounded callbacks or use an appropriate supervised provider. An async timeout depends on cooperation. A late callback return can be discarded after the deadline even though external side effects may already have occurred.

For an unhandled callback exception, `RunResult.detail` preserves the exception class name, not the raw exception message or traceback. To debug, call the function directly on synthetic data in a trusted local script, or catch expected domain errors and return structured non-sensitive diagnostic values through a declared route. Inspect all application logs and payloads separately for sensitive data.

Keep guards and input or output maps small and free of external effects. The preparation, validation and transition phases are distinct; a callback that returns an invalid value may already have changed something outside the process. Give a material operation its own governed action and assessment. A guard or mapper can be revisited under the configured recovery policy.

## Build, review and bind

1. Assemble a named `Blueprint` and call `blueprint.build()`. Choose `durable=True` if the runtime will have a store. Inspect `product.describe()` and any differences from a previously reviewed product.
2. Choose the review path. `product.bind(review)` fits the closed transient local profile in the [first workflow](../README.md#your-first-workflow). For a separate deployment, review the product, runtime configuration, implementations, data access, revisions, permissions and limits outside the incoming job.
3. Supply the independently approved identity to `Factory(product, runtime, reviewed=expected)` or use `Factory.bind(blueprint, runtime, reviewed=expected)`. The latter builds for the runtime's durability. Never let the proposed product calculate its own approval. The build method belongs to `Blueprint`. A bound `Factory` owns the next set of operations.
4. Inspect `factory.describe()`. If you need to control the native chart directly, obtain `product.native()` and use an explicitly reviewed native runtime. Revisit deployment approval whenever implementation, authority or resources change.

### Decide what an independent review covers

A workflow declaration describes structure. A deployment binds that declaration to trusted implementations, permissions, limits, environment and resource access. Neither a successful build nor a previously reviewed structure authorizes a different executable or policy.

- Identify the product, the expected paths through it, the callable implementations and their dependencies.
- Check exact inputs and boundary types, including mapping behavior. Check adverse edges, particularly around expensive or irreversible actions.
- Specify which participant may make each decision, what work may be dispatched, and what the accountable charge or effect means. Keep review and authorization outside the proposed input, including AI-generated values.
- Record an explicit trusted `deployment_revision` for durable execution. Revise it whenever trusted semantics, configuration or resources change. Names and structural declarations alone cannot identify arbitrary Python behavior; replacing code under the same qualified name is not an adequate deployment revision strategy.
- Treat a change to a reviewed deployment as new work requiring review, not as an excuse to alter an existing durable run. A compatible resume must reconstruct the original deployment.

For a short trusted local function, the simple local review suffices. Expand this review when you actually introduce these additional commitments.

## Drive the run

| Need | Call | Return or next action |
|---|---|---|
| Simple synchronous script | `factory.run(value)` | Terminal `RunResult` |
| Same simple profile inside an event loop | `await factory.finish(value)` | Terminal `RunResult` |
| Direct native one-shot calculation | `await runtime.run(workflow, value)` | Terminal `RunResult` |
| Explicit owner for a new run | `async with factory.start(value) as run` or `async with runtime.start(workflow, value) as run` | Save `run.run_id`. Call `await run.advance()`. |
| Scheduled work | `await run.advance_batch(limit=1)` | `BatchStatus` containing `run` status, plan, selection, service count and stop reason |
| Compatible durable return | `async with factory.open(root) as run` or `async with runtime.resume(root, workflow) as run` | Reacquire ownership and inspect pending state before driving. |
| Short durable visits | `managed = factory.managed()`, then `await managed.start(value, limit=1)` or `await managed.resume(root, limit=1)` | A `RunSnapshot` with root, status, requests, budget and value. Unfinished work parks. |
| Cold read | `factory.inspect(root)`, `factory.audit(root)` or `factory.family(root)` | Read the selected view. No decision or dispatch occurs. |

### Own, drive, inspect, exit

Choose one ownership route and make each transition explicit. Do not run a convenience driver and an explicit driver against the same root at the same time. A bounded visit is a scheduling convenience, not a substitute for durable storage, ownership or admission.

| During an owned visit | Operator responsibility |
|---|---|
| Start or reopen | Confirm the reviewed binding, original root, compatible store and any existing pending intent or request. |
| Before driving | Inspect the current phase and any family requests or holds. Decide whether driving is authorized. |
| Advance | An ordinary `await run.advance()` can drive multiple steps. To request a one-activation bound, use `await run.advance(max_activations=1)` where supported. Use `await run.advance_batch(limit=...)` for scheduled service. Inspect the returned status before continuing. A bound on activations does not limit a visit to one external effect. |
| Wait or reconcile | Use the corresponding privileged input route; neither a suggestion nor a log is a decision. |
| Leave | Obtain a quiet parked state for unfinished durable work, or observe terminal settlement and cleanup. Do not presume that leaving an async context parks. |

The synchronous convenience method is useful when your work can finish in one call. Choose an owned run when you need to inspect or act between steps; a durable store is what lets compatible work survive the end of a process. Use one driver per owned run. Use `async with` for decisions, holds, durable work, schedules, managed children or retained sessions. `Managed` requires a durable factory without retained agent sessions or retention across waits. The `limit` on a managed visit bounds activations. A scheduled batch has its own service limit. Neither increases the budget.

### Read the status before acting

A run's current status tells you what the next driver may do. The terminal outcome tells you how the run ended. Neither, on its own, is an external effect assessment.

- `ready` can indicate a bounded visit stopped before completion. Check the current operation and remaining budget.
- `waiting` means a decision may be pending. Check `run.requests`, even if the singular `run.status.request` is empty. A family can have multiple requests.
- `reconciling` calls for inspection of holds, evidence and allowed recovery actions. Escalate uncertain resource release or clock authority.
- `closing` means cleanup is underway. Avoid competing drivers.
- `ended` carries a terminal result. Check the outcome and settlement details before using any output.

An operator should distinguish ready-to-attempt work from completed work. A scheduler can identify structurally available tasks without authorizing their entry. A family barrier can reflect a pending child or linked resource. Read the root's view instead of taking an isolated child as a new independent job.

For a terminal `RunResult`, inspect `outcome` first. `completed`, `failed`, `blocked`, `timed_out` and `cancelled` have distinct meanings. Preserve `reason`, `detail`, `settlements`, `effect_status`, `requires_reconciliation` and `cleanup_status` for diagnosis. A valid value alone cannot establish release or permission to repeat.

## Control dispatch and cost

A native `Policy` can permit or prohibit by `node:`, `action:` or `effect:`. With the standard evaluator, an active prohibition wins. A grant by node or action covers the operation. An effect-only grant must cover the nonempty declared effect set. A matching approval requirement adds a condition to a permit. A trusted native local workflow can omit an explicit policy. For governed work specify one explicitly.

For example, `Policy(permits={"node:prepare"}, prohibits={"node:publish"})` expresses a narrow authorization rather than a trust decision about the entire workflow. A selector names a declared operation; it is not a grant of operating-system, network or provider rights.

**A rule applies only where its selector matches.** A selector matching nothing is ignored without a warning. A misspelled permit supplies no coverage; a misspelled approval or prohibition can leave an otherwise permitted step without the intended consent requirement or veto. A plain node name can stop matching inside a nested workflow, and placement can change node and action names. For an approval or prohibition that should follow reusable work, give the step a stable declared effect, for example `effects={"publish"}`, and target `effect:publish`. Preserve the intended effect during composition. Review the final bound design and verify the actual approval or refusal using harmless inputs before relying on it.

### A refusal is an observable result

This small native example checks that a prohibition wins even when the same node is permitted. It uses only an in-memory list as a dispatch witness.

```python
import asyncio
from ratchetworks import Function, Outcome, Policy, Runtime, Workflow

seen = []

def work(n):
    seen.append(n)
    return n + 1

chart = Workflow("refusal", input_type=int, output_type=int)
chart.add("work", Function(work, int, int), initial=True)
chart.add_terminal("done").connect("work", "done")
policy = Policy(permits={"node:work"}, prohibits={"node:work"})
result = asyncio.run(Runtime(policy=policy).run(chart, 41))
assert result.outcome == Outcome.BLOCKED
assert not seen and result.output is None and result.budget["dispatches"] == 0
print(result.reason)
```

Expected output: `policy_denied`. Permission is eligibility for a declared action, not evidence that the function executed. The runtime can spend a turn considering a refused operation without increasing its dispatch count.

### Choose the budget deliberately

By default `Budget` allows 100 turns and 100 dispatches, with no named grants and a deadline of 1,800 seconds. A `Runtime` with no explicit budget takes its turn and dispatch counts from `max_steps` (100 by default). Its implicit deadline is 1,800 seconds with an explicit policy and `None` otherwise. A derived `Demand.budget()` has no deadline unless you pass one.

Passing `Budget(turns=50)` also brings the default 1,800-second deadline with it. Set an explicit deadline appropriate to the workload; `Budget(deadline_seconds=None)` selects no run deadline where supported. Unscoped retained sessions require a finite run deadline. Review finite scoped session leases and cleanup limits separately. A step timeout, a procedural gate or operation approval window, the overall run deadline and a provider's supervision or stall limit are different bounds. Increasing or removing one does not automatically change the others; likewise a deadline is not proof that a worker stopped. See the complete [time policy matrix](support.md#time-limits).

For example, a calculation needing 20 turns may have no overall deadline, while a finite, cooperative Function timeout still bounds acceptable return. A workflow that waits for a human for a day needs an appropriate decision window *and* run deadline; parking does not reset either. Removing a run deadline does not make policy approval timeless. A procedural gate can be explicitly timeless via reviewed scoped `Preferences(gate_seconds=None)`, subject to the scope caps and any enclosing run deadline. This is not available for operation consent. Keep a finite resource lease and cleanup where applicable.

Optional native `Scope` is a trusted deployment profile. Its `Preferences` resolve stock, deployment defaults, workflow preferences, agent-binding preferences, declared action timeout, node overrides and explicitly delegated run preferences in that order, with later applicable layers taking precedence. Independent `Caps` constrain the result. The approval path and remaining run deadline can impose still smaller bounds. A preference does not allocate budget or grant a permission. Do not treat a job input or participant suggestion as a delegated setting.

Exhaustion can take a turn without entering the operation. Preserve even zero-valued named slots. Use explicit reviewed native budgets for open demand and inspect child grants, especially after pooling limits.

`Budget` tracks turns, dispatches and named charges separately. One turn can be spent considering work that never enters. A dispatched attempt can fail validation and still consume its charges. `run.budget` exposes the local accounting and `run.family_budget` reports family information when applicable. `Demand` estimates possible needs. A requested capacity, deadline or resource profile still requires a deployment grant and actual provider enforcement.

## Decisions

A decision is data tied to a particular request, not a lasting authorization for every similar operation. Use a gate for a workflow choice; use a policy approval when entering an operation requires specific permission.

A procedural `Gate` controls a transition. A policy approval protects an operation. Approval of a gate does not waive downstream checks. Route `approved`, `rejected` and where appropriate `expired` explicitly. An unwired expiration can block a run instead of flowing through an application-defined outcome. A default gate waits 300 seconds; native policy operation consent has a separate default of 300 seconds and can be shortened by matching limits. See [time limits](support.md#time-limits). `ApprovalGate` and `ConsentPath` compose native gate behavior.

| Question for the operator | Correct path |
|---|---|
| Which business choice should this run take? | A procedural gate with its normal output routes. |
| May this specific action enter under its reviewed policy? | A policy approval bound to the exact prepared operation and subject. |
| May an external agent use a tool? | Review the harness and provider's actual permission mechanism; do not mistake a chart gate for a universal tool grant. |
| Did an already-entered operation produce the material effect? | Trusted reconciliation evidence concerning that specific operation, not a retroactive approval. |
| Has the process, session or claim been released? | Actual custody/release evidence. A decision submission does not certify physical release. |

Show the authorized participant the actual current subject, purpose, operation and requested action. Bind the response to the original run ID, request ID, operation ID, subject digest and validity interval. Reject mismatches, stale decisions and changes in the subject. Keep a rejection distinct from invalid input.

With an owned run, submit exactly one of `run.decide(request.approve(source="manual"))` or `run.decide(request.reject(source="manual"))` for an actual human choice. Then drive separately. The following function accepts an existing reviewed durable SDK binding, a quiet parked root, the captured native request and the verified person's Boolean answer. It is for visits with no live retained resources.

```python
from ratchetworks_sdk import submit_decision

async def visit(factory, root, captured, *, approved):
    async with factory.open(root) as run:
        try:
            submit_decision(run, captured, approve=approved, source="manual")
            return await run.advance()
        finally:
            if run.status.result is None:
                await run.park()
```

Inspect the returned status before taking another step. For managed visits, `await managed.submit(root, captured, approve=approved, source="manual")` records a choice and parks, while `await managed.decide(root, captured, approve=approved, source="manual")` also drives. Never identify a request by display text alone, synthesize a replacement decision, answer in a blanket approval loop or convert a generated suggestion into consent.

## Protect durable work

### Prepare the store and environment

Review the [usage guide](tutorials.md) before handling work that needs persistence. In-memory workflows do not require a durable store. A durable deployment requires compatible Python-linked SQLite (at least 3.51.3 with nonzero thread safety), plus an owner-controlled local directory whose mode is exactly `0700`. An ordinary project directory with mode `0755` is refused if it directly contains the store. A dedicated private subdirectory is preferable to changing permissions on unrelated project files. Check the version used by your actual interpreter, not a separate SQLite executable:

```sh
python -c 'import sqlite3; print(sqlite3.sqlite_version, sqlite3.threadsafety)'
```

The required SQLite thread-safety value is nonzero (the reference is 3); a Python build reporting 0 refuses durable storage. Check the [local compatibility requirements](support.md#local-compatibility-boundary). Keep the store outside agent and tool workspaces. The immediate directory containing the database and the companion lock directory must be owner-controlled mode `0700`; protected regular files must have mode `0600` and one link. Use a direct canonical path. Preserve the database, lock directory, sidecars and associated evidence together in place. The store records machine, filesystem and timing facts.

### Plan the durable lifecycle before the first start

1. Choose the original private store path and reviewed deployment, including exact graph, callback revision, approved policy, budget and environment. Save the commitment before invoking work.
2. Decide which boundaries can become quiet: a waiting human decision, a bounded visit between activations, or a reconciliation hold. Use an owned run rather than a terminal one-shot driver if inspection and decision are needed.
3. Save the root ID and monitor ownership. Keep the project store distinct from input and output work areas. A private store is not a general transfer or packaging mechanism.
4. Before releasing a process, establish what was entered, what remains pending and whether resources can retire. Record enough information for the next process to resume the exact same run, not merely similar work.
5. On return, reconstruct the same deployment and confirm its recorded identity before the next activation. If a new revision is wanted, start new work separately; do not migrate or edit a checkpoint to make the old run accept it.

A quiet park is a structured pause; a crash while a callback, material effect or session is active may require reconciliation rather than a normal resume. Durable bookkeeping is not a rollback protocol for an external service.

### Leave work in a recoverable state

Save the root ID early. Park only at a quiet point with `await run.park()` before relinquishing unfinished work. Explicit `park(retire=True)` can retire live resources and invalidate a request tied to a retired session. Check release and inspect the fresh state before any decision. Leaving the context without explicitly parking can close unfinished work.

### Inspect without driving

A cold operator can read a quiet store without loading the workflow. Set `DB` to the original database file, `RUN_ID` to the captured root and `PY` to the trusted environment's interpreter.

```sh
"$PY" -I -B -m ratchetworks --store "$DB" status "$RUN_ID"
"$PY" -I -B -m ratchetworks --store "$DB" events "$RUN_ID" --page --limit 10
"$PY" -I -B -m ratchetworks --store "$DB" history "$RUN_ID" --page --limit 10
```

The CLI opens an existing `SQLiteStore` with `create=False`. Keep the output private. Inspection does not acquire the run's writer lease, advance the workflow or exclude filesystem housekeeping. Paginated history defaults to metadata. A changed head invalidates a snapshot cursor. Restart the read from the new head if necessary.

The cold inspection is useful before reopening after an interruption. A fresh read confirms a recorded state, not that a live owner is absent. Do not expose the output of the CLI in public logs. In particular, distinguish a pending procedural request from a held effect, known terminal result from released resources, and a snapshot revision from a currently authorized write.

### Reopen the original binding

For a bound start, keep the exact original directory, reservation, start record, claim and pin together. Use one driver. A new invocation can run setup before a root exists. Do not infer a start or replay it after a cut. Establish whether a durable root exists, whether it is the claimed root and whether the exact recorded deployment matches. Inspect before a separate explicit resume. An opaque workflow can still use direct native ownership without this binding guarantee.

For SDK return, reconstruct the original runtime and reviewed binding with the existing store. Compare `factory.audit(root)["matches_binding"]`. This checks the recorded workflow and deployment declarations for a nonopaque product at a stable head. A true result does not establish all runtime dependencies or authorize a resume. `factory.inspect(root)` views that run, and `factory.family(root)` explains linked occurrences from the binding. Continue through the root. A child ID alone grants no independent right to resume.

The native resume check includes the Python patch, declaration, bindings, policy, budget, deployment revision and versions of `python-statemachine`, `pydantic` and `agent-client-protocol`, including absence. A scoped environment includes additional facts. Simply adding the optional client can cause a refusal. Restore access to the original compatible deployment and preserve any mismatch evidence. Never move the store, delete its locks or weaken the check.

## Connect an agent deliberately

Connecting an agent changes the trust boundary, not the workflow model. The framework mediates only the documented communication and decisions; the agent harness and provider still own their services and actual external tool execution.

Configure only an explicitly reviewed endpoint. A real endpoint requires a reviewed `AgentProfile` with a literal command, absolute working directory and explicit local trust. Bind it by name with `Runtime(agent_bindings={"worker": profile}, policy=policy)` and grant only the intended actions. Keep credentials, quotas, tools, network policy and provider-side effects under separate control. A capability requirement expresses a condition. It cannot grant a tool call.

Use the optional local ACP protocol when it is the right interface. The prompt is an input, the message is an observation, and its interpreted content is still data. A declaration can restrict what content is sent or accepted, but it cannot retroactively control an external provider's retention or enforce the tools of the peer. Keep any provider authorization decisions separate from workflow authority.

Default operation scope uses a fresh interaction. For retained sessions, review a run-scoped profile, explicit key, final use, retirement branches, time limits, cancellation and release. Unscoped retained sessions require a finite whole-run deadline; scoped sessions still need finite leases. `SessionScope.plan` describes possible exits. Check actual `agent_receipts` and cleanup for the live operation. Resource retention across a wait or recovery is not automatic. Use scoped transport limits where appropriate, and revise the deployment when approved environment inputs change.

### Session and transport operating checklist

- Use absolute reviewed paths and trusted argv. Do not put credentials in argv, prompts, declared configuration or response records.
- Check the peer's negotiated content and session capabilities. Only the bounded local stdio subset is covered by this Alpha profile. A live service, adapter or provider's own tool execution and cancellation behavior are separate responsibilities.
- For scoped transports, review startup/lease/idle limits, byte and character limits, the explicit `environment_keys` allowlist and its `environment_revision`. Rotate the revision when approved environment inputs materially change. An idle limit is distinct from an absolute lease. Neither controls a provider's subscription or billing.
- Explicitly plan the last use of any run-scoped session and what to do on interruption; settle or hold resource uncertainty before reuse. Retained sessions do not imply portable session recovery after process parking.
- When communication fails, separate protocol entry/response, the material operation and actual release. Inspect binding identity, incarnation and turn records where available instead of guessing which session should be reused.

## Track material and release

You can keep ordinary transformations as ordinary Python. When an operation can modify external state, produces a consequential artifact, or claims a scarce resource, record enough evidence to distinguish successful output from a settled effect and released custody.

Advanced `Direct`, `Podman` and `Mounted` routes are experimental for trusted workloads only. They are not general containment, complete worker-group cleanup guarantees or universal CPU/RAM/PID/network quotas. See the [execution routes](support.md#choose-an-execution-route) before selecting supervision. Operating-system argument ceilings are independent of framework staging bounds: `Direct` and `Mounted` stage verified requests up to their 16 MiB request bound on private seekable storage. Do not pass large request payloads in command-line arguments (the kernel has per-argument and aggregate argv/environment limits). Keep large payloads within the declared staging interface.

For an external transform, define the intended artifact set, reviewed tools, exact material inputs, workspace and resource claim. Separate pure preparation from irreversible entry.

1. Use `Inventory` to check inputs and expected names. Keep the original data separate from writable output and private journals.
2. For elementary operations, issue a single ticket with `Operation.issue` during trusted preparation. `bridge.bind` connects an operation to native admission. For a physical component, `Workspace.prepare` binds a declaration, placement, claim, visit and subject. `Workspace.admit` fences entry and records the attempt.
3. Check the actual worker and provider observations. An entry-intent marker is not on its own proof that the worker entered. Where present, `E` describes execution, `M` the material effect, `R` release and `V` validation. `OBS` is restricted to result-only operations. An adverse observation may be useful evidence while earning no positive work.
4. Verify output names, bytes and links with `Artifacts.inspect` and the applicable domain checks. Retain incomplete reports through `Evidence`. A return receipt identifies a result. The application still needs evidence of validity, durable acceptance and any required resource release.
5. If interruption leaves a `busy-` or `held-` claim, an unconfirmed process or an unknown effect, stop using the affected resource. Preserve all attempt records. Match the actual operation, observed process or container, effect, exit and release before considering independent authorization for another attempt.

For a material effect use an explicit `EffectContract` with a trusted assessor. A genuinely result-only step can declare that contract and, where the API permits, applicable failure or interruption safety. Only make those declarations when the actual implementation satisfies them. They are not instructions to suppress an effect inconsistency or allow blind replay. Distinguish `not_dispatched`, `confirmed_absent`, `confirmed_present` and `unknown`. A timeout, process exit or empty directory cannot settle every effect. An unresolved early stop may honestly report `Unreleased` even if no worker was observed entering. Zero late or discarded outputs is not proof that no output frame was ever produced. Use the owning run's recovery and reconciliation interfaces only with the applicable evidence. Never infer rollback or automatic retry from inspection.

[Execution envelopes and limits](support.md) · [Diagnose an interruption](troubleshooting.md) · [Privacy](../PRIVACY.md)

## Decisions and recovery

Recovery is not an automatic repeat. First ask: was work admitted, did it enter, was an effect observed, and is the resource free? If those facts remain uncertain, stop using the affected resource and preserve the original evidence.

On a failed or timed-out operation, first check the effect contract and whether absence was established. A failure response alone cannot establish absence. Policy may terminate the run or unresolved work may require reconciliation before any edge can run. Unscoped retained sessions need a finite run deadline; scoped profiles still have finite leases. Review action and effect selectors as well as nodes. Ancestor node selectors see the run ID and node together. A prohibition still wins, and a child must fit the intersected grants.

### Decide on recovery from facts, not the desired outcome

| Observed boundary | Next safe operator question |
|---|---|
| Refused before dispatch | Was admission refused, and are any previously entered resources from earlier operations still unresolved? Correct only the actual declaration or authority. |
| Entry was authorized, but the process disappeared before an accepted return | Did the operation enter and did it change anything? Preserve its original evidence; unknown is not confirmed absent. |
| A valid result exists while effect assessment or durable acceptance is missing | Which concrete captured invocation produced the result, and is the exact accepted representation available? A similar value from a new execution is not the original result. |
| A material effect is confirmed complete | Is the corresponding result also available and valid, and can the actual claim be released? Completion of a write does not imply that the data can safely be written again. |
| A process exit was observed but physical custody is unresolved | Quarantine the affected claim and obtain independent release evidence. Do not make another dispatch to test whether the resource is free. |
| A durable continuation refuses after a changed revision | Restore the original compatible reviewed deployment, not the appearance of a matching identity. If that cannot be established, preserve the original run. |

For held native durable work, `Reconciliation` is trusted deployment input; `run.reconcile(submission)` records and evaluates evidence and does not itself drive the workflow. Its submission identity, run and operation, expected revision, observation reference, source and observed time must bind to the actual facts. A source label is provenance, not authentication. A supplied exact result additionally needs the original capture identity and the exact valid result, not a model-generated substitute. Conflicting evidence can leave a hold. A later superseding claim needs actual supporting evidence; it cannot turn an unsupported assertion into authority. This interface does not accept a blanket override that asserts resource release or changes clock authority. Inspect the receipt's eligibility and holds before a separate authorized advance. Treat callback repetition as a separate recovery decision, never a default.

Keep the affected operation isolated until its state is understood. Continue independent work only if its own resource, authority and custody are established. A private operator should retain the original records and disclose only appropriately sanitized diagnostics ([troubleshooting](troubleshooting.md), [privacy](../PRIVACY.md)).

### Advanced: application-managed entry

These are optional application helpers, not requirements for a basic factory or native workflow.

With `Application.of`, your callbacks define the record format. `Application.of_series` supplies the reviewed series conventions. Owner requests refer to `subject`, capture tracks `attempt` and `proposed`, and ordinary state uses `revision` and `source`. A console can assemble agent settings. The operator uses `production.lock` and `batches/<batch>` under its work directory. Preserve `order.json`, `root.reserve`, `root.start`, `root.claim` and `root.json` when present. Consult native history before relying on a prior `trace.json` or `summary.json`.

A complete authenticated claim can identify its original root even in a shared store. Without a claim, only a proven dedicated empty origin and a unique compatible initial root on the bound route permit recovery. The explicit resume action can restore a missing reference and then stops with a diagnostic. Verify the restored record before a separate decision to resume. An ambiguous legacy start, active root or later progress cannot authorize this repair. For ordinary work you can still use Blueprint, build, bind and run, or drive a native workflow directly.

## Starting and revisiting a batch

For a new application-managed batch use a private directory under your control. A refused direct managed start can still leave its batch name prepared or reserved before a run root exists. Do not equate that refusal with a clean, reusable name. Preserve the original records; establish whether any run was bound or effect entered before separately using a fresh batch name. For direct managed entry, use `path.mkdir(mode=0o700)` on a fresh path. A process with umask 002 can create a group-writable 0775 directory by default. The effective user must own the directory. For SDK managed-batch directory checks, mode `0755` can satisfy the owner/write restriction; `0700` also protects visibility and is recommended. This does not relax the native SQLiteStore requirement of mode exactly `0700` for the containing directory and lock directory. Preserve the original inode, private 0600 records, parent custody and link checks. Save diagnostics privately before changing permissions. Only remove group or other write access deliberately on a verified directory you own. Never replace a root to bypass a check.

Keep the original ordered grant, deadline, policy, deployment and store. Exact input identity can include mapping order and type distinctions (such as an integer versus an equal-valued float, or positive versus negative floating-point zero). Preserve the representation used for the original commitment rather than normalizing equivalent-looking values. A revised estimate for a new run cannot enlarge an existing grant. Supply the original explicit budget for a compatible unscheduled continuation. A durable record with incomplete identity needs its original verified environment even to consider continuation; a matching budget alone cannot recover missing identity.

Inspect first. Exact pinned compatible runs can retain their existing receipts. For a missing pin, explicit repair checks the original chain, empty work history, store and native claim. Claimless inference requires the dedicated empty start and a comparable matching input. Shared stores require an exact claim. A successful repair stops without driving work. Inspect again before separately requesting continuation. Preserve ambiguous starts without replay.
