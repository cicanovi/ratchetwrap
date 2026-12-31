# Usage guide

[Home](../README.md) · [Quickstart](quickstart.md) · [Architecture](architecture.md) · [Operator manual](manual.md) · [API reference](api.md)

A workflow begins with a simple idea: given a value, do a piece of work and decide what can happen next. RatchetWrap gives that idea a typed, inspectable control structure. You can write the work as ordinary Python, use an agent for a judgment you cannot express deterministically, or bring in application-owned services. The workflow, not a participant's reply, determines the permitted next steps.

This guide progresses from one action to reusable and adaptable definitions. Each inline Python listing is a small, synthetic use of the API; save a complete listing in your own file and run it in the matching environment from [Getting started](quickstart.md). Unless otherwise stated, listings are independent. Early work needs no agent, account, container or database. Later, durable work requires the supported local storage profile; the ACP listing shows configuration only and launches nothing.

| I want to… | Start here |
|---|---|
| Understand the simplest authoring route | [Start from an ordinary function](#start-from-an-ordinary-function) |
| Join typed functions, reuse or replace a part | [Composition and replacement](#composition-and-replacement) |
| Select between alternatives | [Choose a path](#choose-a-path) |
| Refine a value without unlimited repetition | [Feedback and budgets](#feedback-and-budgets) |
| Make failure an explicit part of a chart | [Handle a failed step](#handle-a-failed-step) |
| Declare states and transitions directly | [Native workflow](#native-workflow) |
| Coordinate prerequisites | [Dependency scheduling](#dependency-scheduling) |
| Generate or adapt structure within existing authority | [Dynamic definitions](#dynamic-definitions) |
| Ask a person or preserve work across visits | [Durability and decisions](#durability-and-decisions) |
| Connect an optional reviewed local agent | [Agent communication](#agent-communication) |

Pick the section closest to your problem. The native runtime does not change as you move between authoring levels.

## Start from an ordinary function

A function is already a useful unit of deterministic work. You do not need a workflow if ordinary Python calls solve the problem. A chart starts to pay for itself when you need to inspect structure, choose between paths, distinguish outcomes, preserve a valid boundary across visits or combine reusable components without requiring every caller to understand their internals.

The [first workflow](../README.md#your-first-workflow) uses `LocalReview.sequence` and `review.fragment()` to join two trusted functions and print `completed 2 2`. Select the actual functions once, build the exact closed fragment, bind that review and run it. Building a declaration does not itself execute or authorize it.

### When the short form fits

LocalReview accepts distinct named ordinary unary synchronous functions with one required positional input and an annotated return. The actual concrete annotation objects must be `bool`, `int`, `str`, `bytes` or built-in `list[...]` recursively parameterized by these. Consecutive ports must match. There are no closures, default arguments, function attributes, variadics, generator/async functions, methods, lambdas or postponed/string annotations. Leave `from __future__ import annotations` out of a file using this convenience form, since annotations become strings on the reference interpreter. A local branch also requires a Boolean predicate and compatible alternative outputs.

| Work | Suitable interface |
|---|---|
| Trusted ordinary `def f(value: list[str]) -> int:` | LocalReview, if all other constraints fit |
| `float`, `dict`, optional union or Pydantic model | Explicit typed Step or native Function |
| Async work, explicit configuration or non-default timeout | Explicit typed Step or native Function |
| File uses postponed annotations | Explicit schema objects rather than evaluating strings through LocalReview |
| More general statechart, external effect or reviewed application deployment | Explicit graph and reviewed binding appropriate to the work |

This is a restriction of the small convenience profile, not a limitation of all Python authoring routes. A review checks selected callables and permitted graph structure; it does not verify their globals, dependencies or behavior. Trusted local Python still runs with process privileges. For richer authoring, specify the data contracts and control flow explicitly.

## Composition and replacement

When most of your work is a sequence of transformations, you do not need to wire every state yourself. The SDK composes fragments into a native chart, retaining explicit ports and relationships. See [Your first workflow](../README.md#your-first-workflow) for the short local SDK path.

### Compose the smallest useful part

For a richer definition, an explicit `Step` lets you name the action and its data contract separately from the Python function. A `Pipeline` wires the next continuation of one fragment to the next fragment, while a `Graph` lets you choose its edges explicitly. A `Switch` expresses alternatives with an explicit default. Not every fragment has exactly one exit: when a component can succeed, decline or require another response, wire those exits intentionally.

### Use explicit data contracts

Here is a complete example of a richer typed value: a Pydantic model and an async action. Neither belongs in the restricted LocalReview route.

```python
import asyncio
from pydantic import BaseModel
from ratchetworks import Runtime
from ratchetworks_sdk import Blueprint, Pipeline, Step

class Reading(BaseModel):
    name: str
    celsius: float

async def adjust(reading: Reading) -> Reading:
    return reading.model_copy(update={"celsius": reading.celsius - 0.5})

def label(reading: Reading) -> str:
    return f"{reading.name}: {reading.celsius:.1f} C"

recipe = Blueprint("label", Pipeline(Step("adjust", adjust, Reading, Reading),
                                     Step("label", label, Reading, str)))
flow = recipe.build().native()
result = asyncio.run(Runtime().run(flow, Reading(name="oven", celsius=180.5)))
print(result.outcome.value, result.output)
```

```text
completed oven: 180.0 C
```

| Piece | What it does |
|---|---|
| `Step` | Names a function, its input type and output type |
| `Pipeline` | Joins compatible steps in sequence |
| `Blueprint(...).build()` | Checks the declaration; nothing runs yet |
| `native()` and `Runtime().run(...)` | Provide the native workflow and execute it |

Inside a program already running an event loop, use `await Runtime().run(flow, value)` rather than another `asyncio.run`.

The adjustment returns a new typed value, and the label stage converts it to text. Explicit Step names and schema objects describe those ports. `build().native()` provides the whole native chart for this trusted author to run, not a second executor. There is no need for a separate review object merely to construct and directly run a trusted chart in the native runtime. For independently supplied definitions or privileged deployments, the appropriate review and grants remain necessary.

A schema check is not a business criterion: decide whether this measurement is acceptable in your own application. Pydantic may coerce input values, such as the text `"3"` to an integer. Use a strict schema where coercion is unsafe. The fact that a live typed object works in memory does not establish that its type is eligible for durable encoding.

### Reuse one part at multiple placements

This next listing declares two occurrences of a reusable typed fragment. It requires the SDK and builds the definition without running a callback. The product exposes a declaration-dependent SHA-256 identity. This listing prints the blueprint name and digest length rather than hard-coding a hash.

```python
from ratchetworks_sdk import Blueprint, Pipeline, Step

def double(value: int) -> int:
    return value * 2

compute = Step("compute", double, input_type=int, output_type=int)
design = Blueprint(
    "double_twice",
    Pipeline(compute.place("first"), compute.place("second")),
    input_type=int,
    output_type=int,
)
product = design.build()
print(product.name, len(product.describe()["identity"]))
```

```text
double_twice 64
```

Building checks the graph and creates a manifest. It builds a description of work, not a running application. It neither executes `double` nor authorizes the deployment. Use `product.describe()["identity"]` and the rest of the manifest for review; digest length alone is not proof of correctness or approval. The two occurrences have distinct structural paths; shared resource claims, if present, are not duplicated into new independent resources merely by placement.

Choose the binding path deliberately:

- **Simple local work:** `LocalReview.sequence(...)` and `product.bind(review)` apply to a restricted, closed transient graph of trusted named unary functions. The reviewed shape and selected functions must match exactly. This does not certify their global state, dependencies or host effects.
- **Explicit deployment:** inspect `product.describe()`, review the implementation and deployment independently, and bind `Factory(product, runtime, reviewed=expected)` with the independently approved product identity. Do not derive `expected` from the incoming product as its own approval. Build with `durable=True` when binding a durable runtime.

The placed, explicitly typed design above is an example of the second authoring route, rather than a `LocalReview` shortcut. For non-local signatures, operations, settings or richer control flow, use an explicitly reviewed deployment rather than trying to force a design into the shortcut.

### Change a definition without rewriting its surroundings

A Python function can parameterize a design. In this short comparison, only the callable at the first named action changes:

```python
from ratchetworks_sdk import Blueprint, Pipeline, Step

def plain(name: str) -> str:
    return f"Hello {name}"

def warm(name: str) -> str:
    return f"Welcome back, {name}"

def trim(text: str) -> str:
    return text.strip()

def greeting(write):
    return Blueprint("greeting", Pipeline(Step("write", write, str, str), Step("trim", trim, str, str)))

before = greeting(plain).build()
after = greeting(warm).build()
for change in before.diff(after):
    if change["path"] != ["identity"]:
        print(change["before"], "->", change["after"])
```

```text
__main__.plain -> __main__.warm
```

The comparison excludes the encompassing identity field to display the meaningful declaration differences. This is not a proof that changed behavior, cost, timing or effects are equivalent. Callback bodies are not universally hashed. A changed implementation with the same qualified name and revision may not be detected; record the changed deployment revision and re-review the implementation when semantics change.

Keep the interfaces of reusable parts small. Name their placements and let consumers depend on their declared input, output and exit contracts, not internal implementation details. At the Editions layer, a `Station` can hold nested lowerable parts. Use `station.at(path)` to select a named part, `station.replacing(path, replacement)` to construct a proposed design, and `station.changes(other)` to review differences. Inspect the resulting product as well; a structural difference is not a complete deployment review.

A replacement may keep the same ports but change timing, external effects, demand or authority. Re-review those properties along with the shape. Prefer a new separately identified build and binding for deployment changes. See [Dynamic definitions](#dynamic-definitions) for the distinct, limited mechanism for adoption during a run.

### Move between abstraction levels

RatchetWrap's higher layers remain connected to the native runtime:

- `Built.native()` returns the complete checked native workflow, not just the component's final action.
- `Fragment.attach(workflow, initial=...)` is a trusted authoring route into an existing native builder; the caller finishes wiring it and is responsible for the full declaration.
- `Child(name, workflow, ...)` embeds a whole workflow or SDK product as a child rather than flattening it into its last leaf.
- `Blueprint.expert(name, materializer, revision=..., config=...)` is an explicit raw native escape. The materializer must supply a fresh native workflow or resolved definition. Its opaque declaration limits automatic comparison and review.

Use whichever level makes the work easiest to understand. There is no requirement to use a higher-level abstraction merely because one is available.

## Choose a path

Use an explicit graph when the next action depends on the value produced by the current one. Both paths below return text; the action names refer only to synthetic messages, not an actual payment or permission to spend.

```python
import asyncio
from ratchetworks import Runtime
from ratchetworks_sdk import Graph, Step

def total(prices: list[float]) -> float:
    return sum(prices)

def pay(amount: float) -> str:
    return f"pay {amount:.2f}"

def ask(amount: float) -> str:
    return f"ask about {amount:.2f}"

def small(ctx) -> bool:
    return ctx.value < 100

graph = Graph()
graph.add(Step("total", total, list[float], float), initial=True)
graph.add(Step("pay", pay, float, str))
graph.add(Step("ask", ask, float, str))
graph.terminal("done")
graph.link("total", "pay", when=small)
graph.link("total", "ask")
graph.link("pay", "done").link("ask", "done")

flow = graph.blueprint("invoice").build().native()
for prices in ([20.0, 30.0], [80.0, 90.0]):
    print(asyncio.run(Runtime().run(flow, prices)).output)
```

```text
pay 50.00
ask about 170.00
```

The sum 50 matches the first guard and returns a message from that route. At 170 the guard does not match; the unguarded fallback leads to the other message. Each route reaches the same successful terminal. The first matching guarded transition is selected, so order is meaningful.

Links from a state and event are tried in declaration order; put the unguarded fallback last. A guard must return an actual Boolean. A native or explicit SDK guard receives the context, whereas the restricted LocalReview.branch predicate receives a value. When the small local profile fits, `LocalReview.branch(head, guard, yes, no)` offers a shorter route. Keep guards deterministic, fast and free from irreversible actions. Compatible ports and explicit success/adverse exits matter for every alternative. A procedural gate is different from a Boolean predicate: it asks for a decision, rather than granting consent based on a computed value.

## Feedback and budgets

Some work cannot be completed in one pass. You may need to assess an attempt, correct it, assess it again, and stop when the acceptance criterion is met or a bound is exhausted.

A loop needs three things:

1. A named point to revisit.
2. An explicit condition for leaving or taking another route.
3. An enforceable allocation for the repeat work, with a meaningful outcome when it runs out.

Use a native cyclic chart, the SDK's `RepeatUntil` connector, or a `Refine` composition that joins proposal, validation or assessment, repair and exhaustion behavior. In `Refine`, select an appropriate guard, charge and exhaustion outcome. Charge each permitted correction to its named allocation. Keep failed validation, exhaustion, a human rejection and an unknown external effect separate: these are not interchangeable instructions to try again.

Here the input has five characters and each improvement appends one. Three edits suffice; one does not. The named charge limits attempts at the improvement action:

```python
import asyncio
from ratchetworks import Budget, Outcome, Runtime
from ratchetworks_sdk import Graph, Step

def check(text: str) -> str:
    return text

def improve(text: str) -> str:
    return text + "!"

def good(ctx) -> bool:
    return len(ctx.value) >= 8

graph = Graph()
graph.add(Step("check", check, str, str), initial=True)
graph.add(Step("improve", improve, str, str, charges=("edits",)))
graph.terminal("done")
graph.terminal("limit", Outcome.BLOCKED)
graph.link("check", "done", when=good)
graph.link("check", "improve")
graph.link("improve", "check")
graph.link("improve", "limit", on="exhausted")

flow = graph.blueprint("polish").build().native()
for edits in (3, 1):
    result = asyncio.run(Runtime(budget=Budget(named={"edits": edits})).run(flow, "Hello"))
    print(result.outcome.value, result.state, result.output)
```

```text
completed done Hello!!!
blocked limit None
```

With sufficient allocation the successful terminal returns the improved text. Once edits are exhausted the chart reaches its blocked terminal instead of producing a false successful output. Turn and dispatch limits still apply; choose those bounds in addition to named charges. External effects, if added to a loop, must have separately reviewed semantics. A failed result, an unacceptable draft and an uncertain prior effect are not interchangeable reasons to repeat an action.

### What a budget counts

| Limit | Meaning |
|---|---|
| `turns` | Bounds the run's visits and work progression, including gates |
| `dispatches` | Bounds operations that actually begin |
| `named` | Independently bounded charges the design declares, such as edits |
| `deadline_seconds` | Bounds elapsed run time, including waiting and time spent parked |

An admitted attempt that fails still spends its charge under the accounting model. Increasing a limit cannot establish that an earlier attempt had no effect. Defaults and the difference between an explicitly configured overall deadline and action limits are explained below and in [Support](support.md#time-limits).

### Estimate separately from authorizing

The Editions `Demand` value helps describe and compare prospective work. For an authored closed estimate, the following requests capacity for three two-step passes, each containing one fetch:

```python
from ratchetworks_sdk.editions import Demand

fetch = Demand(2, 1, fetches=1)
parse = Demand(2, 1)
estimate = fetch.then(parse).times(3)
print(estimate.budget())
```

```text
Budget(turns=12, dispatches=6, named=mappingproxy({'fetches': 3}), deadline_seconds=None)
```

The first two arguments are turns and dispatches. This declaration yields a requested budget of 12 turns, 6 dispatches and 3 named `fetches` charges. It does not execute anything or grant those allocations. `then` combines sequential demand, `either` describes alternatives, and `beside` combines demand for concurrent work. Estimates depend on the authored bounds and the actual graph; open or unmeasured demand must not be presented as a finite measured guarantee.

At deployment, the runtime uses an approved native `Budget` to account for turns, dispatches and named charges at the applicable boundaries. Entries that fail after dispatch can still consume allocations. The clock deadline is a separate choice.

The native `Budget()` default is 100 turns, 100 dispatches and a 1,800-second deadline. With no explicit budget, `Runtime` uses 100 turns and dispatches (or the supplied `max_steps`), a 1,800-second deadline if an explicit policy is present, and no deadline otherwise. A closed `Demand.budget()` has no deadline unless one is specified. Choose an explicit reviewed deadline based on the work; where the profile permits, `Budget(deadline_seconds=None)` disables the runtime deadline, not count or named limits. Unscoped keyed sessions require a finite run deadline. Reviewed scoped sessions still require a finite lease and cleanup limits. Provider timeouts and physical limits are separate.

See [control dispatch and cost](manual.md#control-dispatch-and-cost). A finite allocation limits work under the defined accounting model; it does not ensure that an attempted result will be useful.

## Handle a failed step

A meaningful fallback is an explicit control-flow choice, not a generic instruction to retry. The synthetic computation below raises immediately and never contacts a service:

```python
import asyncio
from ratchetworks import Runtime
from ratchetworks_sdk import Graph, Step

async def ask_service(question: str) -> str:
    raise ConnectionError("service unavailable")   # Synthetic failure before any external call.

def use_default(question: str) -> str:
    return f"No answer yet for: {question}"

graph = Graph()
graph.add(Step("ask", ask_service, str, str, timeout=120), initial=True)
graph.add(Step("default", use_default, str, str))
graph.terminal("done")
graph.link("ask", "done")
graph.link("ask", "default", on="failed")
graph.link("ask", "default", on="timed_out")
graph.link("default", "done")

flow = graph.blueprint("answer").build().native()
print(asyncio.run(Runtime().run(flow, "Which bridge is oldest?")).output)
```

```text
No answer yet for: Which bridge is oldest?
```

The first action failure is handled by the named fallback. The timeout edge is declared but is not exercised by that immediate exception. The substitute action returns text honestly describing the missing answer; it does not invent a successful provider response.

This listing uses no explicit policy or scope. Under an explicit `Policy`, an unresolved failure or timeout need not follow the wired `failed` or `timed_out` edge: the runtime can end or hold the run instead. For a step whose failure genuinely leaves no effect behind, declare `effect_contract=EffectContract("result_only", failure_safe=True)` (import `EffectContract` from `ratchetworks`). A trusted assessment of effect absence can also establish a safe failure. Do not label an arbitrary service call or agent as failure-safe merely to enable a fallback; cleanup and applicable recovery rules still govern progression.

A function has a 60-second default action timeout unless configured. A blocking synchronous function cannot be forcibly preempted with an asynchronous timeout: it may finish after the deadline, have its result discarded and leave effects behind. Cooperatively written async work can respond to cancellation, but external results and custody must still be established. Do not use timeout tuning as a substitute for understanding external side effects.

For local development, reproduce a safe synthetic input with the underlying function or narrowly scoped diagnostic. Recorded exceptions identify the type rather than dumping sensitive messages and tracebacks into durable records. Read [Troubleshooting](troubleshooting.md) for privacy-aware error handling.

### Interpret a terminal result

| Outcome | Consider before further work |
|---|---|
| completed | Read output and applicable effect/release facts, check your application criterion |
| blocked | Find the missing grant, denied decision, exhausted allocation or refused route |
| failed | Identify the state and reason; distinguish a local calculation from an uncertain external effect |
| timed_out | Identify the relevant deadline and whether the work physically stopped |
| cancelled | Establish ownership, outstanding effects and release before further work |

The terminal driver returns a RunResult with outcome, state, output when applicable, and additional accounting/effect fields. Owned visits return status, which need not contain a terminal result. Read the outcome rather than equating any nonempty return with success or assuming no effects occurred. The result does not authorize another attempt.

## Native workflow

State machines are a useful way to make a process explicit. A state says where work is; an action performs work; an event describes what happened; a transition says where that event may lead.

Here is a small, trusted local calculation with a single success transition:

```python
import asyncio
from ratchetworks import Function, Outcome, Runtime, Workflow

def double(value: int) -> int:
    return value * 2

flow = Workflow("double", input_type=int, output_type=int)
flow.add("compute", Function(double, input_type=int, output_type=int), initial=True)
flow.add_terminal("done", outcome=Outcome.COMPLETED)
flow.connect("compute", "done", on="succeeded")

result = asyncio.run(Runtime().run(flow, 21))
if result.outcome == Outcome.COMPLETED:
    print(result.output)  # 42
else:
    print(result.outcome, result.reason)
```

```text
42
```

There are two separate concerns here. The function implements the transformation; the chart declares that its successful execution leads to a completed terminal. Neither the function name nor the terminal state name is itself proof of success. The runtime performs validation and returns a typed result.

Within an existing event loop, use `await Runtime().run(flow, 21)` instead of `asyncio.run`. This is a local terminal driver, without a durable store or interactive decisions. Do not use this shortcut for managed scheduling or workflows that need ongoing ownership.

When adding states, keep these distinctions in mind:

- Type the workflow and action inputs and outputs. Native validation can coerce according to the declared Pydantic schema; use strict schemas when coercion is unsafe.
- Add an action for each meaningful piece of work. Put repeatable, read-only selection logic in guards or maps, not irreversible effects.
- Connect transitions for the actual events supported by each node. Guards receive a context, not just the current value. For the same source and event, define guards in priority order and place the single optional unguarded fallback last.
- Choose terminal outcomes that preserve the difference between completion, failure, refusal, timeout and cancellation. A terminal result and an external effect or release are different facts.

Use the [native API index](api.md) for signatures and source links.

A terminal state defines a result class; a successful action does not automatically make the complete workflow successful. An explicitly handled adverse event can have a meaningful alternative and ultimately lead to a completed terminal.

| Declaration | Role |
|---|---|
| Function | Callback and value contract |
| Initial state | Where the workflow begins |
| Edge and event | Which outcome permits the next transition |
| Guard | Read-only selection condition for that event |
| Terminal and outcome | What the end of the chart means |

For multiple transitions from a state, reason about the events separately. A guard should select work, not perform another side effect; introduce an action for meaningful changes.

## Dependency scheduling

A statechart tells you how an item of work progresses. A dependency plan helps choose **which** item is eligible next when a body of work has multiple prerequisites.

At native level:

- `Task` and `Plan` describe work, prerequisites, routes and criteria.
- `Schedule` selects eligible work and links it into the chart's declared routes.
- `Return` returns a disposition to the scheduling flow. Resolve prerequisites against committed evidence and record judgments against the selected applicable criteria.

Do not count missing evidence as either accepted or inapplicable simply because it makes a later task easier to select. A task's execution, its disposition and its accepted evidence serve different roles.

For two synthetic tasks, the second receives evidence of the first. The plan describes the dependency; the schedule selects eligible work and the chart routes it into an action:

```python
import asyncio
from ratchetworks import (Criterion, Disposition, Function, Judgment, Plan,
                          Runtime, Schedule, Task, Workflow)

DONE = Criterion("done", "1")

def gather(prior, order, resolve):
    return [order.task.id, *(resolve(ref) for ref in order.prerequisites)]

def work(parts: list) -> str:
    return " after ".join(parts)

def settle(result):
    evidence = result.evidence
    if evidence is None:
        return Disposition("blocked", "no result")
    return Disposition("accepted", "done", evidence, (
        Judgment(DONE, True, evidence.value_id, evidence.settlement_id, "done"),))

tasks = [Task("wash", route="work", scope=("kitchen",), criteria=(DONE,)),
         Task("cook", route="work", scope=("kitchen",), criteria=(DONE,), prerequisites=("wash",))]
plan = Plan("dinner", "1", tasks, required=("wash", "cook"))

flow = Workflow("dinner")
flow.add("schedule", Schedule(plan, 2, ("work",), ("kitchen",), settle), initial=True)
flow.add("work", Function(work, list, str), order_input_map=gather)
flow.add_terminal("done")
flow.connect("schedule", "work", on="selected").connect("work", "schedule")
flow.connect("schedule", "done", on="complete")

async def main():
    async with Runtime().start(flow) as run:
        batch = await run.advance_batch(limit=10)
        return batch.run.result.output

print(asyncio.run(main()))
```

```text
cook after wash
```

The input mapper receives the selected order and resolves its prerequisite references. The settlement callback records a disposition and judgment for the declared criterion. This small criterion simply checks the presence of returned evidence; a real workflow should supply its actual application acceptance rule, including meaningful adverse results. A declaration of acceptance is not independent proof of an arbitrary external effect.

The schedule allows two selections, and the visit's limit of ten is sufficient to finish both. A limit of one bounds the selection work in that visit, not the number of Python instructions, external effects or every possible internal action. A larger visit limit does not override the plan, budget, selected routes or remaining authority.

A useful separation is plan (eligibility), schedule site (selection and routing), settlement/disposition (evaluation of evidence), and visit (how the owner drives work before reading status).

Drive scheduled work with owned visits, using `await run.advance_batch(limit=1)` when you want a bounded batch to service at most one selection. This is not the same as a deadline, a dispatch grant or a guarantee of one action. Inspect the returned batch and status before making the next visit. One composed definition may contain one schedule site; child workflows may have their own plans.

If work items genuinely need concurrent execution, use a `ParallelGroup` with explicit membership, capacity, resource claims and result collection or reduction. A plan's available work is not automatically a parallel pool. Use the least complicated ordering that meets your requirements, and consult the [operator manual](manual.md) for the correct driver.

## Dynamic definitions

It is often useful to choose a definition from data: a different route for a classified request, a specialized child workflow for a proposed plan, or a replacement for a completed stage. There are distinct mechanisms for choosing among known paths, creating a new child, and adopting a live region change.

1. **Choose a known path.** Prefer an explicit guard, `Switch` or plan route when the alternatives are already known.
2. **Generate a bounded definition.** Use a `Registry` to bind reviewed symbols and configurations to native actions, conditions and schemas. A trusted builder can produce a `GraphSpec` using `GraphBuilder` or validated data. A `Subworkflow.generated` child resolves its declaration through the permitted registry and remains subject to the existing grants and limits. SDK `Generated` is a higher-level composition route.
3. **Adopt a declared change.** Use an `AdaptiveRegion` to describe a protected edit region, permitted operations and checkpoint. Preview the proposal, wait for the authorized quiescent boundary, and request the adoption through the owning run. A preview or an agent suggestion does not adopt a change. Never mutate a live chart directly or use adoption to erase active work, pending decisions or external obligations.

When a participant proposes a definition, treat its response as untrusted data. Resolve only the reviewed symbols and accepted configuration. Do not execute arbitrary generated code or grant extra budget or effects merely because the proposal says they are necessary. Review details and supported boundaries in the [API and source index](api.md).

| Desired change | Existing authoring mechanism | What not to infer |
|---|---|---|
| Use an alternative already defined | Guard or switch | Authorization for arbitrary new operations |
| Change the next independent deployment | Build, compare, review and bind a new design | Permission to replace active work |
| Construct a bounded child from accepted structured data | Registered native child or SDK Generated | Extra capability, allocation or unreviewed code |
| Change a permitted region at an authorized quiet point | AdaptiveRegion and owning-run adoption | Permission to erase obligations or extend grants |

A newly reviewed definition for subsequent independent runs is usually simpler than live adoption. Choose the least ambitious mechanism that solves the problem. See [Architecture](architecture.md) for the boundaries of generation, composition and controlled adaptation.

## Durability and decisions

A one-shot local run ends inside the calling process. A durable run may wait for a real decision, stop at a bounded visit or preserve records across compatible process restarts. Those needs change the execution contract. Add durability because your work requires it, not as a prerequisite for writing a workflow.

### Choose the deployment and keep its identity

- Check the Python-linked SQLite version (3.51.3 or later with nonzero thread safety) and filesystem prerequisites in [Install](quickstart.md#check-your-installation) and [Support](support.md). Select a protected local directory under the owner's control, outside agent and tool workspaces.
- Create the `SQLiteStore` at a deliberate canonical path for a new deployment. Bind it to a reviewed `Runtime(store=store, deployment_revision=...)` with a deliberate policy, budget and equivalent compatible deployment configuration. Build SDK products for durability.
- Keep the exact store, compatible interpreter and dependency versions, declaration, deployment revision, grants and configuration together. Save the root run ID promptly. Do not move or replace a database or its lock directory to bypass a compatibility failure.

### Choose how to own a visit

Native ownership uses `async with runtime.start(workflow, value) as run` and `await run.advance()`. Inspect the resulting status (and the request collection where applicable). At an appropriate quiet point with unfinished work that can safely relinquish ownership, explicitly `await run.park()` before leaving the context. To return later, reopen the original store with `create=False` in an otherwise compatible deployment and use `async with runtime.resume(root_id, workflow) as run`.

A durable SDK factory provides `factory.start(value)` and `factory.open(root_id)` for the same explicit ownership model. For short, separate, non-retaining visits, `managed = factory.managed()` with `await managed.start(value, limit=1)` and `await managed.resume(root_id, limit=1)` returns a snapshot and parks unfinished work when applicable. This interface requires the compatible durable profile; it does not take custody of retained sessions.

Do not treat parking, opening or inspecting a run as an instruction to dispatch another action. If a run has resources or effects still unresolved, follow the applicable reconciliation and retirement path rather than assuming it is safe to park or repeat. See the [operator manual](manual.md) for lifecycle details and cold inspection.

Choose a driver by ownership needs, not by the number of nodes:

| Need | Driver |
|---|---|
| Ordinary local terminal work | Native Runtime.run coroutine; bound simple SDK run outside an event loop or finish inside it |
| Interactive decisions, inspection or a dependency schedule | Owned Runtime.start / Factory.start, advance or advance_batch, current decisions |
| Continue a compatible local durable run | Original store and runtime.resume or durable Factory.open |
| Short discrete visits through a supported non-retaining durable deployment | Factory.managed and its documented visit interface |

Durability changes how work begins, waits, releases ownership and continues. It does not require a larger authoring abstraction or an agent.

### Handle a real decision

A procedural `Gate` selects a next route from an operator's choice; a policy approval makes an otherwise permitted operation conditional on a specific decision. Approval of one gate does not authorize all downstream actions.

When a run presents an approval request, show the actual current request and subject to the authorized participant. After verifying the person's choice, the native `request.approve(source="manual")` or `request.reject(source="manual")` constructs the decision. Submit that decision to the owning run with `run.decide(decision)`; advancing work is separate. Use the corresponding managed decision route when you are driving bounded durable visits. Never manufacture a consent response, blanket-approve pending requests, or reuse an earlier decision for a changed subject.

These examples supply synthetic choices in code. Record manual provenance only for an actual authorized person's response.

The following small in-memory graph demonstrates both gate paths. Its action named publish only uppercases a string, and publishes nothing. In a real application supply the actual authorized participant's decision about the current request; do not automatically approve all work.

```python
import asyncio
from ratchetworks import Outcome, Runtime
from ratchetworks_sdk import ApprovalGate, Graph, Step

def draft(topic: str) -> str:
    return f"Notes on {topic}"

def publish(text: str) -> str:
    return text.upper()

graph = Graph()
graph.add(Step("draft", draft, str, str), initial=True)
graph.add(ApprovalGate("review", label="editor", timeout=3600))
graph.add(Step("publish", publish, str, str))
graph.terminal("done")
graph.terminal("declined", Outcome.BLOCKED)
graph.link("draft", "review")
graph.link("review", "publish", on="approved")
graph.link("review", "declined", on="rejected")
graph.link("review", "declined", on="expired")
graph.link("publish", "done")
flow = graph.blueprint("article").build().native()

async def main(approve: bool):
    async with Runtime().start(flow, "bridges") as run:
        await run.advance()
        request = run.requests[0]
        # Submit a scripted response to this specific request.
        run.decide(request.approve(source="automatic") if approve
                   else request.reject(source="automatic"))
        status = await run.advance()
        return status.result.outcome.value, status.result.output

print(asyncio.run(main(True)))
print(asyncio.run(main(False)))
```

```text
('completed', 'NOTES ON BRIDGES')
('blocked', None)
```

The first advance reaches the waiting decision. This intentionally small graph presents only one request; for a workflow with multiple requests identify the correct current subject rather than blindly taking the first one. Submitting the decision and advancing are separate actions. An approved gate selects its own transition, not every downstream effect.

The example gives this gate an hour. The default gate window is five minutes; the policy approval window and any parent/run deadline may be shorter. A displayed nested request expiry need not include all enclosing limits. Expiry and refusal remain distinct conditions even when they lead to the same blocked terminal.

View existing state before continuing. Preserve unknown effects and unsettled claims. Durability preserves a record and checks compatible continuation; it cannot by itself prove that external work was rolled back, safely repeatable or released.

### Preserve a decision across visits

When a task must outlast an owned visit, use supported local durability. The next listing creates a disposable protected local store and performs two visits with the same reviewed declaration. It needs the [SQLite requirement](quickstart.md#check-sqlite-for-durable-runs), uses synthetic approval and does not perform an external effect.

```python
import asyncio, os, tempfile
from pathlib import Path
from ratchetworks import Budget, Outcome, Runtime, SQLiteStore
from ratchetworks_sdk import ApprovalGate, Graph, Step

def draft(topic: str) -> str:
    return f"Notes on {topic}"

def publish(text: str) -> str:
    return text.upper()

def article():
    graph = Graph()
    graph.add(Step("draft", draft, str, str), initial=True)
    graph.add(ApprovalGate("review", label="editor", timeout=7 * 24 * 3600))
    graph.add(Step("publish", publish, str, str))
    graph.terminal("done")
    graph.terminal("declined", Outcome.BLOCKED)
    graph.link("draft", "review")
    graph.link("review", "publish", on="approved")
    graph.link("review", "declined", on="rejected")
    graph.link("publish", "done")
    return graph.blueprint("article").build(durable=True).native()

def runtime(database, *, create):
    return Runtime(store=SQLiteStore(database, create=create), deployment_revision="article-1",
                   budget=Budget(deadline_seconds=None))

async def begin(database):
    async with runtime(database, create=True).start(article(), "bridges") as run:
        await run.advance()
        await run.park()
        return run.run_id

async def finish(database, run_id):
    async with runtime(database, create=False).resume(run_id, article()) as run:
        run.decide(run.requests[0].approve(source="automatic"))
        status = await run.advance()
        return status.result.output

os.umask(0o077)                                  # keep the store private to you
database = Path(tempfile.mkdtemp()) / "runs.sqlite"   # use a folder you keep
run_id = asyncio.run(begin(database))
print(asyncio.run(finish(database, run_id)))     # this can be another process, later
```

```text
NOTES ON BRIDGES
```

The first owner reaches a pending decision, parks the run and returns its ID. The protected store directory must be owned by the process user and have mode exactly `0700`; a normal project directory may fail that requirement. The temporary directory in this example is created for this purpose. The later context reopens the original store, recreates the same declaration and resumes that ID before submitting the synthetic decision. These visits occur within this example's Python process. The lifecycle also supports compatible separate process visits with the original deployment and recorded run ID; this small example is not a crash or power-loss exercise. The listing retains its temporary directory, so don't aim it at a real application store.

This example intentionally chooses a one-week gate and removes the whole-run deadline. Other limits remain in force: named/count allocations, action timeouts, enclosing operations, decision windows and provider requirements. A gate inside an enclosing workflow remains subject to the enclosing operation and overall runtime deadlines, even when its request advertises a later expiry. Choose both the inner and outer limits deliberately, as described in [Support](support.md#time-limits). Waiting and parking count toward applicable deadlines; some retained agent deployments require a finite run deadline.

Keep the original deployment revision and recorded configuration. Change the deployment revision when a callback's semantics change: callable bodies are not universally rehashed, and reusing declarations and revision after changing code can allow a stored run to continue with different code. A compatible original declaration is not permission to bypass unresolved effects. Follow the owning-run reconciliation path when custody, external results or release are uncertain.

Learn more in [Manual](manual.md), [Troubleshooting](troubleshooting.md) and [Support](support.md).

## Agent communication

An agent is appropriate when a task needs a probabilistic interpretation, judgment or proposed result that you do not want to hard-code. It is not necessary for work that ordinary deterministic functions already express.

Install optional ACP support and configure a reviewed compatible local endpoint deliberately. Use an `AgentProfile` with a trusted literal executable argument vector, controlled absolute working directory and explicitly reviewed trust and environment. Bind that profile by name in the runtime and use an `Agent` node with the appropriate authority, data contract, limits and requirements. SDK compositions can wrap these interactions without changing the underlying authority model.

The following is **configuration shape only**. Replace the placeholders only with an independently reviewed compatible local program and directory. The listing builds a definition and runtime but starts no endpoint; there is no expected agent response.

```python
from ratchetworks import Agent, AgentProfile, Policy, Runtime
from ratchetworks_sdk import Graph, Native

profile = AgentProfile("writer", ("/path/to/your/agent",), "/path/to/its/folder", trusted_local=True)

graph = Graph()
graph.add(Native("suggest", Agent("writer", lambda topic: f"Suggest a title for {topic}", str, str, timeout=300)),
          initial=True)
graph.terminal("done")
graph.link("suggest", "done")

flow = graph.blueprint("title").build().native()
runtime = Runtime(agent_bindings={"writer": profile}, policy=Policy(permits={"node:suggest"}))
```

The profile selects the reviewed path, command and working directory. The action references the binding by name, describes input/output and declares its own timeout. The policy permits that action at the node; the harness's tools, credentials, network access and permissions remain separate. The chart routes a successful reply. This governed example does not promise a fallback after an uncertain failure; adverse links require a truthful failure contract and compatible recovery behavior, as explained in [Handle a failed step](#handle-a-failed-step). A real application should inspect and validate the reply and independently establish its external effects and resource release.

A useful neuro-symbolic pattern is to give the agent a narrowly scoped task, validate the returned data with a deterministic step, and route that data according to the chart. Use a human decision before sensitive actions when appropriate. A rejected permission request is not tool success; an agent's request for access is not authorization; its statement that something happened is not independent evidence of an external effect or resource release.

The ACP endpoint's tools, MCP connections, credentials, network access and provider-side quotas are separate deployment concerns. Use the supported subset deliberately and never send sensitive data or launch a real service without authorization. See [Manual](manual.md), [Agent communication support](support.md#agent-communication) and [Privacy](../PRIVACY.md).

## Continue authoring

Most workflows mix some subset of these ideas. Start with a typed transformation or an explicit native chart, compose it once reuse becomes useful, add bounded loops and scheduling when work grows, and introduce decisions, durability or providers only at the boundaries where they matter. Keep the work itself understandable at each step.

The [architecture guide](architecture.md) explains how these concepts fit together. The [API and source index](api.md) provides exact names and entry points, and the [operator manual](manual.md) documents the lifecycle and evidence required when real work leaves the process.
