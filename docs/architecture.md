# Architecture: from a workflow to a factory

[Home](../README.md) · [Tutorials](tutorials.md) · [Operator manual](manual.md) · [API reference](api.md) · [Limitations](../LIMITATIONS.md) · [Support](support.md)

RatchetWrap is a general-purpose neuro-symbolic, state-machine-based workflow and factory-building framework for Python.

A statechart gives work a structure: what state it is in, what actions are available, what events can occur, and how those events lead to the next state. A factory brings this model to a reusable process composed of participants, operations, materials, checks and outcomes. The framework supplies the structure and reusable execution mechanisms; the application supplies the work and its definition of success.

The architectural aim is to keep three properties together:

- **Ease:** a small trusted local workflow fits into ordinary typed Python. You should not need to adopt a whole application infrastructure to compose a few functions.
- **Reliability:** make decisions, authority, budgets, state transitions and observable outcomes explicit where they matter. Preserve uncertainty instead of disguising incomplete work as success.
- **Flexibility:** reuse a part, wire an explicit graph, introduce a child or select a more specialized interface without abandoning the native execution model.

**Easy, reliable flexibility:** simple when desired, sophisticated when needed, reliable throughout, general by construction. These are design goals, not unconditional guarantees. Correctness depends on the declaration, deployment, actual providers and the supported execution profile.

If you are building your [first workflow](../README.md#your-first-workflow), the first two sections are sufficient. The remainder explains why larger systems use the same architecture, rather than requiring an entirely different framework.

## The neuro-symbolic model

Consider a process that receives information, performs deterministic calculations, asks for a qualitative assessment if necessary, and prepares a result. Every operation may be simple Python. An AI agent can participate at the particular step that benefits from interpretation. An answer is input to a declared decision or validation, not a command that redefines the workflow's authority.

```text
                   application goals, types and constraints
                                   |
                         declared state machine
                                   |
       typed input ───> permitted action ───> validated value / event
                             ^                        |
                             |                 ordered transitions
                 deterministic operation,             |
                 person or optional agent     next action / wait / outcome
```

The symbolic layer expresses control flow, conditions, types and permitted entry. A neural participant can propose, interpret or assess within that structure. Human participants make explicit decisions through current requests. A deterministic-only workflow needs no neural participant at all.

Consider two ways to use exactly the same design principle:

| Purely deterministic process | Mixed process |
|---|---|
| Parse a value, check it, calculate a result. | Parse a value, ask an agent to suggest a classification and validate the suggestion. |
| A failed check selects the declared adverse path. | An unacceptable suggestion selects a declared revision, escalation or refusal path. |
| The statechart selects the next authorized step. | The same statechart controls continuation; the suggestion is not a new permission. |

Introducing a model does not mean giving the model responsibility for policy, scheduling, recovery, approval or resource ownership. Introduce a model when a part of the work benefits from model reasoning. Introduce a human decision when someone has to authorize or judge something. Otherwise, use ordinary typed code.

Diagrams throughout this page are conceptual, not executable definitions. In an actual run a refused operation may never enter; a malformed return may fail validation after entry; an unresolved effect or resource hold may prevent a safe next step.

## One runtime, several ways to author a chart

The native package and the SDK are two ways to work with the same execution model.

```text
                          your application
                functions, goals, policies, providers, UI
                      /                       \
                     /                         \
         direct native authoring           SDK authoring
           Workflow, Function         Steps, graphs, components,
           and native controls          stations and assemblies
                     \                         /
                      \                       /
                       checked native definition
                                 |
                         bound native Runtime
                                 |
                          owned Run / family
                                 |
                 statechart, admission, accounting,
                 execution, validation and progression
                    |                         |
          optional local durable store    optional integrations
```

The SDK builds and drives native definitions; it does not introduce a competing scheduler, policy engine or persistence system. Its abstractions make composition, deployment and inspection repeatable. Native-only programs can omit the SDK altogether. A durable store or external provider is an optional dependency of a selected deployment, not a mandatory layer of a local calculation.

| Package & namespace | Layer | Responsibility | Representative entry points |
|---|---|---|---|
| `ratchetwrap` (`import ratchetworks`) | **Native core** | Frozen workflow definitions, statechart compilation, policy evaluation, human gates, turn/dispatch/named budgets, dependency plans, local `SQLiteStore` persistence, and run ownership | `Workflow`, `Function`, `Gate`, `Policy`, `Budget`, `Plan`, `Schedule`, `SQLiteStore`, `Runtime`, `Run` |
| `ratchetwrap-sdk` (`import ratchetworks_sdk`) | **Composition kernel** | Composable graph fragments, typed ports and lenses, structural placement, diffable manifests, and projection into native `Workflow` builders | `Step`, `Pipeline`, `Switch`, `RepeatUntil`, `Graph`, `Fragment`, `Blueprint`, `Built`, `Child` |
| `ratchetwrap-sdk` (`import ratchetworks_sdk`) | **Components & lifecycle** | Narrow in-process function review, explicit factory binding, bounded repair loops, approval routing, discrete managed visits, and bounded regional adaptation | `LocalReview`, `Factory`, `Managed`, `Refine`, `ApprovalGate`, `ConsentPath`, `AgentTurn`, `Generated`, `AdaptiveRegion` |
| `ratchetwrap-sdk` (`ratchetworks_sdk.editions`) | **Editions authoring** | Higher-level role composition, nested part inspection and replacement, closed demand estimation, series batching, and operator console recipes | `Demand`, `demand`, `Part`, `Station`, `Series`, `ReviewPlan`, `ExecutionPlan`, `Application`, `Console` |
| `ratchetwrap-sdk` (`ratchetworks_sdk.infra.*`) | **Infrastructure adapters** | Optional workspace/material tracking and experimental local process or container worker protocols | `Worker`, `Operation`, `Inventory`, `Workspace`, `Artifacts`, `Direct`, `Podman`, `Mounted`, `LocalPeer` |

An application's code belongs around these layers, not inside the framework's control engine. Application-specific models, service configuration, artifacts, quality criteria and operator interfaces remain the application's responsibility. External tools and services are optional integrations.

These responsibilities are not a mandatory stack of wrappers. A direct native `Function` and two SDK `Step` fragments can be part of the same authored design. A small program can use only the first row. A larger program can use SDK helpers to assemble a native declaration and then drive it explicitly.

## Choose the level you need

Think in terms of how much of a system you are describing, not in terms of levels you must unlock. The shorthand L0–L6 is a conceptual map of authoring scope, not a runtime mode, a hierarchy of required wrappers or a set of names you import. Most programs use one or two scopes and stop there. You can mix scopes of authorship, move down to explicit native definitions, or stay at the simplest route.

| Scope (`L0–L6` map) | Practical question | Typical entry points | Decisions you own |
|---|---|---|---|
| **L0 · Native chart** | Which exact states, events, and ordered guards control execution? | [Native workflow](tutorials.md#native-workflow), `Workflow`, `Function`, `Runtime` | State names, schemas, guard priority, terminal outcomes, runtime policy and budget |
| **L1 · Values & functions** | Can this be expressed as typed local Python functions in sequence or branch? | [First workflow](../README.md#your-first-workflow), `LocalReview`, `Pipeline`, `Demand` | Function correctness and dependency safety, port types, closed demand estimates |
| **L2 · Parts & operations** | Does this step cross a participant, workspace, material, or external tool boundary? | `Part`, `infra.operations.Worker`, `infra.operations.Operation`, `Workspace` | Resource claims, ticketed entry, effect observation, artifact verification, custody release |
| **L3 · Units & loops** | How do I package a multi-step stage, adverse exit, or bounded repair cycle? | `Step`, `Graph`, `Cell`, `Station`, `Refine` | Named exits (`succeeded`, `failed`, exhaustion), repair charges, repeat bounds |
| **L4 · Multi-unit systems** | How do nested stages share resources, schedules, or replaceable roles? | `Part.replacing`, `Assembly`, `Series`, `ReviewPlan` | Shared resource contention, nested placement prefixes, total family demand |
| **L5 · Bound deployment** | Which exact reviewed graph, policy, store, and revision am I authorizing to run? | `Blueprint.build`, `Factory`, `Factory.bind`, `Application` | Independent product identity check, `deployment_revision`, `SQLiteStore`, agent/worker bindings |
| **L6 · Running operation** | Did the run produce an acceptable domain result and leave external resources clean? | Operator interface, `RunResult`, cold CLI `python -m ratchetworks`, `Reconciliation` | Domain acceptance, pending human approvals, unresolved effects, quarantined `Unreleased` workers |

A frequent starting point is two named, trusted local functions. You can describe this using `LocalReview.sequence`, turn the exact reviewed selection into a fragment with `review.fragment()`, then build and bind a `Blueprint`. For richer schemas, asynchronous or configured functions, explicit `Step` or native `Function` provides a route without broadening the deliberately strict local-review grammar. To see the distinction and its accepted types, read [LocalReview](api.md#localreview-what-is-accepted-and-where-to-go-next).

A simple design need not include a resource protocol, application wrapper, approval system or durable store if no matching problem exists. Introduce a capability when you can identify the requirement it addresses; retain the interfaces and explicit control choices you already understand.

## From description to execution

The distinction between description, authorization and execution is central.

| Phase | Primary calls | What it establishes | What it never establishes |
|---|---|---|---|
| **1. Describe** | `Step`, `Pipeline`, `Graph`, `Blueprint`, or `Workflow` | Typed port connections, entry state, ordered guards, named exits, and declared charges or effects | That a Python callback is side-effect-free, sandboxed, or permitted to run |
| **2. Build** | `Blueprint.build(durable=...)` -> `Built` | Structural graph completeness, path uniqueness, manifest digest (`Built.describe()`), and valid native chart projection (`Built.native()`) | Deployment approval, provider availability, or immutability of imported Python modules |
| **3. Review & bind** | `Built.bind(review)` or `Factory(product, runtime, reviewed=expected)` | Either a closed in-process `LocalReview` check over exact function objects, or an explicit match between `Built`'s identity digest and an independently approved deployment `Runtime` | That code edited in place under an unchanged `deployment_revision` is unchanged, or that external tools behave safely |
| **4. Own & drive** | `Factory.run` / `finish`, or `async with Factory.start` / `open` / `Runtime.start` / `resume` | Policy admission, turn and dispatch debiting, action invocation, schema validation, guard transition selection, and durable checkpoint commits | That a schema-valid return value satisfies domain quality or that a timed-out call left external systems untouched |
| **5. Inspect & settle** | `RunResult`, `Factory.inspect` / `audit`, `SQLiteStore.inspect`, `Run.reconcile` | Recorded outcome, committed values, budget ledger, `effect_status`, `requires_reconciliation`, and `cleanup_status` | Permission to substitute optimistic assumptions or automatic retries for missing release/effect evidence |

### What a definition contains

A native `Workflow` is a builder. It declares named actions, one initial action, terminal outcomes and event-driven connections. Its frozen definition is the executable structural snapshot used for a run. Actions wrap trusted computation, an optional agent turn, a gate, a schedule or other native control. A guard evaluates a `Context` for a candidate transition and must return a real Boolean. Guards follow declaration order, with an unguarded fallback last for a given source/event.

A state name is an application identifier. The integration translates it to a distinct internal chart identifier and a singleton tuple value solely at the adapter boundary; state names returned to the runtime and stored in records remain the original strings. This keeps ordinary valid names distinct from Python StateMachine attributes without introducing a second transition algorithm. The underlying chart evaluates ordered guards and the adapter observes the actual winning transition when the runtime requests transition acknowledgment.

A terminal outcome is not assumed merely because an action returns. A permitted transition must actually lead to the appropriate next state or terminal. For example:

```text
                 ┌── succeeded, guard true ──> accepted terminal
   validate ─────┤
                 ├── succeeded, otherwise ──> revise / review
                 └── failed ─────────────────> declared failure path
```

In this shape the action can succeed while the value does not meet a quality criterion. That is distinct from the action itself failing. Declare both paths explicitly when the distinction matters. A failure edge is eligible only when settlement and recovery rules allow progression. Cycles must have an intentional exit and a bounded grant; a chart is not required to be acyclic.

### What a build contains

A `Blueprint.build()` creates a `Built` product. Its manifest describes the checked graph, named paths, associated declarations and product identity. `Built.describe()` exposes structural information. `Built.native()` rechecks the declaration and returns the native workflow or expert resolution. `Built.diff(other)` compares declarations; it does not compare two arbitrary Python functions for semantic equivalence.

There are two important binding routes:

- For a small transient local profile, `LocalReview` checks an exact closed selection of trusted functions and their supported grammar. `Built.bind(review)` rejects a product outside that selection. The application author chooses and trusts the functions; this is not independent authorization of a graph supplied by an untrusted participant.
- For an explicit deployment, obtain a reviewed product identity and bind a matching reviewed native `Runtime`. `Factory(product, runtime, reviewed=expected)` binds an already built product; `Factory.bind` builds from a blueprint with the runtime's durability. An automatically computed digest is evidence about the declaration, not its own approval.

The declaration identity records important structural and configuration information. A name, revision, manifest, digest, or type is not a proof of the code's behavior. A callable body, mutable globals, a dependency or an executable can change while a familiar declaration remains. Keep original deployments for continuation and explicitly change deployment revision when semantics change.

### How admission and control flow fit together

Consider an action that requires a named charge, explicit permission and an owner decision. The chart declares the action and connections; the runtime admits or refuses work under the applicable policy, request, requirements, grants and resource rules. An owner decision has to match the actual request. The entered action can consume its allocation even if its later execution or validation fails. The native chart handles progression using the resulting event and ordered guards.

```text
    declared state
          |
          v
   applicable operation / permission / requirements / grant
          |                           \
          | permitted                  \ withheld, denied, exhausted
          v                             v
   required consent? ── wait ──> real decision       refusal / hold
          |                                          (as applicable)
          v
   admit and account
          |
          v
   dispatch to selected operation
          |
          v
   observe + validate result / effect / release
          |
          v
   native event + actual winning transition
          |
     next state or declared terminal
```

This is the conceptual relationship, not a statement that every admission uses all gates or that every refusal can progress. A plain trusted local declaration can omit explicit policy. Under the standard evaluator an active prohibition wins; consent does not add a missing grant. A charge incurred at entry is not automatically refunded because an action produces an invalid result. A chart does not transition to a proposed target simply because a callback intended to do so. For scheduled and managed progression, the actual acknowledged edge is important evidence, including when two candidate edges share a target.

Policy, approval, budget and guard are different concepts:

| Control | Question answered |
|---|---|
| Policy | Is this declared operation permitted under the applicable deployment rules? |
| Approval | Did the required decision-maker grant consent to this particular request and subject? |
| Budget and claims | Is there sufficient authorized allocation and appropriate resource access for this entry? |
| Guard | Given the actual event and context, which declared transition applies? |
| Validation | Does this input, output or mapped value fit its declared contract? |

None of these alone establishes the trustworthiness of arbitrary Python. See [API: policy, budgets and effects](api.md#policy-budgets-and-effects) and the [Operator manual](manual.md#control-dispatch-and-cost) for configuration and limits.

### Own a run, or take a bounded visit

A workflow definition describes intended work; a run is an actual controlled execution. Use the convenience driver when you expect a terminal result within its simple supported profile. For waiting, scheduling, ownership and resumption, use the explicit run lifecycle.

| User intent | Interface |
|---|---|
| Complete a small bound local workflow outside an event loop | `Factory.run(inputs)` |
| Complete that simple profile within async code | `await factory.finish(inputs)` |
| Complete a native workflow with the appropriate driver | `await runtime.run(workflow, inputs)` |
| Start or reopen a run you own explicitly | `Runtime.start` / `resume`, SDK `Factory.start` / `open` |
| Allow another decision or bounded work interval and then preserve a resumable state | Drive an owned `Run` and park at a supported quiet durable boundary, or use `Managed` visits for eligible deployments |
| Observe a stored run without driving it | Supported cold inspection / audit |

```text
        start ──> owned active run ──> advance ──> outcome available
                     ^                  |                   |
                     |                  +── waiting ────────+
                     |                         |
                     |               decide / continue
                     |                         |
                     +──── reopen <── park at quiet durable boundary
```

This drawing omits adverse and reconciling states for readability. Waiting is not a terminal outcome, parking is not cancellation, and inspection is not authorization to continue. A request may be expired when the operator tries to decide. A cancelled or interrupted operation may have an uncertain effect or release. Parking requires a compatible durable run and a quiet allowed boundary; a context manager and a receipt do not make arbitrary live resources resumable. See [Deployment and readback](api.md#deployment-and-readback), [Durability and decisions](tutorials.md#durability-and-decisions) and [Manual](manual.md).

## Composability: reuse behavior without multiplying authority

Composition works because a fragment separates its internal actions from its declared entry and exits. Types constrain the values passed between pieces. Named placements distinguish repeated occurrences, while the runtime retains the semantics of the connected native chart.

```text
       entry                                       exit
         |                                           ^
         v                                           |
    [ first/ ... ] ─── declared continuation ───> [ second/ ... ]
         |                                           |
    occurrence A                               occurrence B
         \                                           /
          +───────── one shared literal claim ───────+
```

The occurrences are distinct descriptions of work; the shared claim, if they both require it, remains shared. Naming two paths does not produce two exclusive resources or double a grant. Literal child identities and shared charges remain literal.

### Choose the right composition boundary

| Composition boundary | When to use it | What to keep explicit |
|---|---|---|
| A single `Step` | A function or configured callback | Input/output schemas, implementation, effects, requirements and charges where relevant |
| A `Fragment` in a `Graph` or `Pipeline` | Reuse a subgraph, or wire adjacent actions | Named entry, continuations, adverse events, repeated placement |
| A structure of parts, cells or stations | Reuse roles and replace larger subcomponents | Compatible placement and scope, role contracts, verification and demand |
| A `Child` | Preserve a complete nested native workflow or SDK product | Child binding, policy and grant; its own explicit control |
| A native `ParallelGroup`/SDK group component | Declare bounded multi-member work | Independent member inputs, grants, claims, capacity and reduction/collection |

At SDK level, `Fragment.place(prefix)` gives a fragment distinct occurrence paths. For physical work already bound to specific workspace or claim settings, use a corresponding structural placement route rather than simply changing strings. For a named schedule, rebuild the routes or preserve the entire workflow as a child.

A `Station` can contain another lowerable unit. A `Child` can embed another blueprint or built product. A nested station can be replaced via the part interface, yielding a new declaration which needs a fresh review. This relationship can be repeated at multiple levels. Lower a part within a suitable scope, inspect the resulting paths, connect its explicit exits and check the resulting native chart.

```text
                  workflow with declared continuation
                               |
                          Child boundary
                     /          |          \
                entry       internal chart      outcome
                            /     |      \
                         action, branch,  inner child
```

Do not flatten a complex child into its last step just because you only want the output. Its internal control, authorization, grants and adverse observations matter. A child starts under the same native execution system; a grant and child policy are bounded by the applicable family/deployment authority. An extra level of composition issues no new grant by itself. Placement or nesting can change which approval and prohibition selectors match; verify the effective rules on the final design. See [Control dispatch and cost](manual.md#control-dispatch-and-cost).

### Change a part, not the whole system

When comparing an existing design and a replacement, distinguish interface equivalence from semantic equivalence. Matching input and output types are useful, but a replacement may spend different allocations, acquire different resources, make more disclosures, change effects or require new consent.

A `Part.replacing(path, value)` and `Built.diff(other)` support inspecting a proposed change before it is deployed. For example, you may replace only a calculation within a nested station, compare its declaration, lower the changed version and review its revised resources and identity. This is a new proposed design, not a request to mutate the executing instance of the previous product. A comparison that finds no structural difference does not prove that mutable globals, callable bodies and external dependencies are identical.

Use explicit links for real continuations. An inspectable fragment can still be unsuitable for a given placement or deployment. When composing native code, use `Built.native()` for the whole checked native workflow, or `Fragment.attach` to finish wiring inside a trusted native builder. `Blueprint.expert` provides an explicit raw native root escape with revision and configuration; opaque declarations limit automatic comparison. See [composition and replacement](tutorials.md#composition-and-replacement) and [the composition API](api.md#composition-and-explicit-review).

## Control structures solve different problems

A useful chart need not be a linear pipeline or an acyclic task list. Each mechanism corresponds to a different kind of work.

| Shape | Purpose | Boundary |
|---|---|---|
| Sequence | Follow a declared continuation | Match ports and meaning, including non-success exits |
| Branch | Choose a declared path based on a result or condition | Order guards and preserve fallback semantics |
| Cycle | Revisit work or improve a candidate | Explicit stop condition, finite approved allocation, distinct exhaustion outcome |
| Dependency plan | Select eligible work based on prerequisites and applicable evidence | Explicit schedule and return route; evidence is neither automatically accepted nor inferred |
| Parallel group | Run declared members with controlled collection/reduction | Explicit capacity, resource claims and family grants; not a distributed scheduler |
| Generated child | Resolve a proposal into a new bounded definition | Trusted registry, accepted configuration, existing limits and authority |
| Replacement or adaptation | Reconfigure a design or adopt an authorized regional change | Re-review deployment changes; live adoption only in declared regions at permitted quiet boundaries |

These structures are complementary. A plan-selected task can run a child workflow, and that child can contain a bounded assessment-and-repair cycle. A branch can choose among specialized parts. A simple workflow does not need scheduling just because scheduling is available.

### Iteration is explicit

A feedback loop might be suitable when a first result can be assessed, revised and assessed again. Define what counts as acceptable, which action performs the revision, what allocation a correction consumes and what happens when work is exhausted.

```text
      propose or calculate
               |
          check / assess
        /              \
     acceptable        needs improvement
        |                     |
       done             allowed revision?
                         /            \
                       yes             no / exhausted
                        |                  |
                       repair              declared adverse exit
                        |
                 return to check or propose
```

A native chart expresses these edges directly. SDK `Refine` is a reusable composition route for related propose/check/repair paths. The assessment determines whether further work would be valuable, not whether more authority exists. Reserve a named charge for bounded correction. A loop that always asks to try again must still respect its allocation and time policy.

### Scheduling is about eligible work, not one global chart

A plan describes tasks, their routes, criteria, dependencies and applicability of prior evidence. A statechart describes how admitted actions progress. One definition can declare one native `Schedule`; a plan can cover many tasks and child definitions can own their own schedules.

```text
       task A ──────────> task C
       task B ──────────> task C
         required prerequisite results / applicable evidence

       Schedule ─ selected ─> declared task route ─> Return ─┐
          ^                                                  |
          └────────────── settlement / next choice ──────────┘
          |
          └── complete ──> declared completion route
```

A selector receives a bounded view of eligible choices and proposes a selection, repeat, rebase, completion or abstention. The scheduler checks the proposal against the current plan and relevant evidence. A task name or a result alone is not a sufficient prerequisite; declared applicability and the recorded references matter. Settlement interprets the worker result against declared criteria. Selection, service, success and evidence acceptance are different observations.

An owned run can use `advance_batch` with an explicit visit limit. A batch limit bounds service in that visit; it is not an authorization to invent tasks, overwrite a rejected settlement or disregard exhausted selection/allocation bounds. Read [the scheduling API](api.md#plans-schedules-and-evidence) for important supporting types.

### Parallelism preserves shared constraints

A parallel group declares a set of members and capacity; each member has an identity, child definition, optional grant, input mapping and relevant claims. The runtime's family accounting and resource checks preserve the applicable limits across the admitted members. If two members need the same exclusive resource, their logical independence does not make that resource independently available. Join acceptance and the observed release of individual resources are distinct. Capacity is not a CPU quota, and multi-member execution is not cross-host coordination.

### Estimation does not grant work

A `Demand` estimate can describe proposed needs for supported compositions. Sequence, alternatives, concurrent members and repetition combine estimates differently; a series with open selection or unspecified headroom may not have a closed bound. Use conservative authored allocations for such cases.

It is the reviewed `Budget` that authorizes native accounting, not the estimate alone. Neither a proposed amount nor a declared resource profile establishes actual provider enforcement. Acquiring more work opportunities through composition or adaptation does not itself increase the grant. See [reading estimates](api.md#reading-estimates-and-exact-identities).

### Adaptation remains inside a declared envelope

Two distinct changes are possible:

- **Generate a new child:** a trusted registry resolves an input proposal to a bounded definition using known component symbols, schemas and guards. The proposal cannot introduce arbitrary executable authority. SDK `Generated` supplies a useful declaration and preview route.
- **Adapt a live region:** declared edit rules and checkpoint/arrival contracts restrict changes to permitted boundaries. Automatic or manual adoption still uses the enclosing policy and limits. The region cannot simply abandon an active operation or remove its unresolved evidence.

```text
      data proposal
           |
      registry + declared bounds
           |
       resolved candidate ──> review/check scope and admissibility
           |
      approved continuation, or refusal
```

Preview is not live adoption. A valid new graph does not overwrite an existing operation's effect or release evidence. `AdaptiveRegion` helps declare and preview a region; the owning run mediates actual adoption through the protected route. An application with no need for runtime generation or adaptation is better served by an ordinary static composition.

## Execution, evidence and persistence

An operation can have multiple observable dimensions:

- Was work intended, admitted and dispatched?
- Did the operation return a value conforming to its schema?
- Did the application assess the result as acceptable?
- Did an external effect occur, fail to occur, or remain unknown?
- Was the result committed where required, and was the resource actually released?

These questions often have different answers. An output may validate while an associated worker's release remains uncertain. A refusal before dispatch is not the same as an action that entered and failed. Preserve the distinctions in statuses, settlements, effect observations and cleanup instead of collapsing them into a Boolean result.

| Evidence | What it might establish | What requires separate evidence |
|---|---|---|
| Declaration, pin or operation identity | Which work/configuration was selected | That it entered or completed |
| Dispatch or entry observation | That the corresponding boundary was crossed | Valid result or external success |
| Return and validation | A received value under an expected type contract | Quality, external effect, independently observed custody |
| Effect assessment | A trusted observation of presence, absence or uncertainty | A different operation's effect or actual process release |
| Release observation | Cleanup in the scope actually observed | Comprehensive provider or host containment |
| Cold inspection | A recorded history/current projection | Permission to re-execute, revise or clear a hold |

### Persistence is for continuity

The in-memory profile is appropriate for small trusted local work. Durable operation adds a compatible local SQLite store and deployment identity. It retains protected records of the execution and checks identity and environment conditions before resuming. The owning driver can advance, wait for a real decision, park at a permitted quiet point, inspect or reconcile unresolved work. Cold inspection returns a recorded view without driving the workflow.

```text
       original reviewed declaration + deployment identity
                           |
             run identity + committed local records
                           |
         supported quiet park / recorded unresolved hold
                           |
    later local process + matching deployment and protected store
                           |
       inspect ───> permitted resume / reconcile / refusal
```

The reference environment is trusted local CPython 3.12 on Linux x86_64. Durable use requires Python-linked SQLite 3.51.3 or newer with nonzero thread safety, compatible local locking and WAL behavior, protected storage and clock-domain conditions. The directory directly containing the store and its lock directory must be owned by the effective user with mode exactly `0700`; protected regular files require `0600` and a single link. This is stricter than the SDK managed-batch directory rule. In-memory use does not require that newer SQLite floor. Keep the original store and accompanying lock/sidecar state intact. Check the actual linked library, not only an installed command-line SQLite tool.

Resume is not automatic reinterpretation of a stored application's data under newly selected semantics. Preserve the original matching definition, deployment revision and supported storage environment. The framework checks declared identities; changing a callable body under an unchanged name and reused revision may not be detected. Change the revision when behavior changes; retain the previous matching deployment for the run. See the [support boundaries](support.md).

A store cannot undo or prove a remote write simply by recording an interruption. Do not repeat an unknown external effect just because a stored output is missing. Use the recorded status and the applicable reconciliation interface to establish what is safe; an eligible observation alone does not authorize another dispatch. RatchetWrap does not promise portable, migrated or multi-host continuation, arbitrary exactly-once external effects, sudden-power-loss survival or universal physical cleanup.

### Time and resources are separate controls

A whole-run deadline, individual action timeout, approval expiry, agent protocol deadline, session lease, provider progress-stall detection and cleanup limit serve different purposes. Setting a long run budget does not silently remove other bounds. For supported work, an explicit `Budget(deadline_seconds=None)` removes only the whole-run timeout. Unscoped retained sessions require a finite whole-run deadline, whereas reviewed scoped transport contracts retain finite session leases and cleanup bounds. Waiting and parking can still consume applicable deadline time. A shorter enclosing run or operation bound can apply even if a nested request appears to have more time remaining.

A synchronous trusted Python callback executes within the process and cannot be forcibly preempted by its ordinary Function timeout. A late return can be refused after effects already occurred. Optional process adapters implement particular bounded protocols and must be assessed according to that route's actual behavior. The complete default and configuration table is in [Support](support.md); consult it before using long-running, idle or retained work. A count budget does not grant operating-system limits or external quotas.

## Trust boundaries

### Trusted Python and deployment

Callbacks, builders, guards, mappers, policy and assessment code, and provider adapters are trusted deployment code. They can have host privileges. A type check occurs at a data boundary; it cannot retroactively undo effects. Review the code and dependencies, including behavior not fully represented in a manifest. For an unhandled callback exception, `RunResult.detail` records the exception class name rather than its raw message or traceback; this narrower reporting design is not a blanket privacy guarantee for every record.

Use a restricted local profile deliberately, not as a general execution sandbox. Prefer explicit schemas and composition where richer work is needed. No wrapper makes arbitrary application code trustworthy.

### Humans and agents

The workflow owns control decisions and explicit transitions. Agent Client Protocol (ACP) transports information to and from an agent. A participant's response remains data until the declared application and runtime boundaries handle it. A human decision must bind the current request. The agent harness owns access to its tools, MCP connections and external service configuration; a workflow capability requirement cannot grant arbitrary external tools.

The optional supported ACP surface is a bounded local stdio v1 subset. A generated proposal, prompt instruction, result receipt or agent assertion of completion does not create a permission, consume a human approval on someone's behalf or establish comprehensive cleanup.

### External workers and materials

Process custody, filesystem artifacts, external material effects and application validation require the relevant evidence. A declared budget does not enforce host resources by itself. The elementary worker and the advanced direct supervision and Podman routes have different prerequisites and controls. Direct supervision and physical container routes are experimental for trusted workloads, not qualified universal isolation or complete interruption cleanup.

An entry marker is evidence about a boundary, not proof of completion. A later empty process listing, local result or permission refusal does not independently prove complete physical release. If custody remains unknown, keep it unknown and reconcile before reuse, rather than assuming absence or authorizing a retry.

### Sensitive information

Keep disclosure, credentials, provider selection, logs, stores and material workspaces under deliberate application and operator control. Review data before granting an agent or worker access. The framework provides mechanisms for particular boundaries, not automatic end-to-end confidentiality. See [Privacy](../PRIVACY.md) and [Security](../SECURITY.md).

## A practical design checklist

Before introducing another component, ask:

1. What is the actual unit of work, and what are its input, output and meaningful adverse outcomes?
2. Can this be ordinary trusted Python, or does a participant really need to reason or decide?
3. What must be governed at entry? Which permissions, resource claims, allocations or approval subject apply?
4. Is the chart structure static, iterative, dependent on previous evidence, reusable as a child, or genuinely adaptive?
5. Do I need to finish in one visit, wait for an owner decision, or preserve local state across visits?
6. What observations establish result, effect and release, and what remains uncertain after interruption?
7. If I replace a part, how will I review the resulting identity, compatibility, authority and cost?
8. What deployment, provider and data boundaries must be preserved?

You do not need all of these mechanisms in every workflow. For two pure functions, the relevant questions are mostly about types, trusted code and control. For a durable process with approvals and external resources, more of them become important. The value of a common execution model is introducing these boundaries where they matter without requiring the same complexity for every simple action.

[Tutorials](tutorials.md) · [API reference](api.md) · [Operator manual](manual.md) · [Support](support.md) · [Privacy](../PRIVACY.md)
