# RatchetWrap SDK

The composition SDK for RatchetWrap, a general-purpose neuro-symbolic workflow and factory-building framework for Python.

**Simple when desired, sophisticated when needed, reliable throughout, and general by construction.**

Write ordinary Python functions and assemble them into explicit workflows. As your workload grows, add reusable components, decisions, bounded refinement, local durable execution or reviewed providers. Native state-machine execution remains the underlying model; the SDK is an authoring and lifecycle layer, not a separate runtime.

This is 0.1 Alpha, version `0.1.0a1`. The intended reference environment is Linux x86_64 with CPython 3.12. Interfaces may change. Install matching native and SDK artifacts from the same build in a clean environment; verify exact identities.

## Install the matching packages

Use a trusted, matching framework source tree and a clean environment. From the full source root:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip --isolated --disable-pip-version-check install . ./packages/ratchetwrap-sdk
.venv/bin/python -m pip --isolated check
```

Install the native package alone if you do not need the SDK. For optional local ACP support, use `".[acp]"` and `"./packages/ratchetwrap-sdk[acp]"` in place of those two install paths. Dependencies must come from a trusted package source. Pip isolated mode is not offline mode; installing source may resolve runtime and build dependencies. To install from verified local dependency archives only, add `--no-index --find-links /absolute/path/to/verified-wheels` to the install command, using your actual complete dependency directory. The full-source quickstart explains offline installation and artifact builds.

If you already have the package archives rather than the complete framework source, use the matching actual native and SDK archive or wheel paths in the same clean environment. Use the approved matching `0.1.0a1` artifacts and compare their actual hashes. A standalone SDK archive is not the complete source tree or a substitute for the native distribution. Never mix matching-looking filenames from different source revisions.

| Distribution | Python import |
|---|---|
| `ratchetwrap` | `ratchetworks` |
| `ratchetwrap-sdk` | `ratchetworks_sdk` |

The SDK depends on its matching exact native package version. Do not mix legacy distributions that install the same import paths. The optional advanced host helpers `ratchetworks_frames` and `ratchetworks_guest` are included in the SDK.

A quick dependency and import diagnosis from the environment you just created is:

```sh
.venv/bin/python -m pip --isolated check
.venv/bin/python -c 'import ratchetworks, ratchetworks_sdk; print(ratchetworks.__file__); print(ratchetworks_sdk.__file__)'
```

The commands show package consistency and where imports were loaded. They do not establish provider compatibility or exercise application behavior. If you see a historical or unrelated source location, correct the environment before using a workflow.

## Your first workflow

This short inline usage example needs no agent, account, container or database. Save it in your own Python file and run it with the new environment's interpreter.

```python
from ratchetworks_sdk import Blueprint, LocalReview

def tokens(lines: list[str]) -> list[str]:
    return [word.casefold() for line in lines for word in line.split()]

def distinct(words: list[str]) -> int:
    return len(set(words))

review = LocalReview.sequence(tokens, distinct)
factory = Blueprint("words", review.fragment()).build().bind(review)
result = factory.run(["Red red", "BLUE", ""])
print(result.outcome.value, result.output, result.steps)
```

The expected output is:

```text
completed 2 2
```

`result` is a native `RunResult`. The output is the number of distinct words; the step count is the number of actions. `LocalReview` selects the exact trusted stages and `review.fragment()` makes the matching closed fragment. Binding that review creates the restricted local deployment. Building checks the declaration; binding establishes the chosen local reviewed configuration; running executes the work. This does not establish purity or confine Python; these functions and their dependencies execute with your process privileges. Check `result.outcome` before using `result.output`.

The same short-form concept supports `LocalReview.branch(head, guard, yes, no)` with its limited typed value/predicate structure. If another party supplies a graph, keep their declaration distinct from the independently trusted selection rather than relying on self-review. Move to explicit Step or native Function as soon as the problem calls for richer types, settings or lifecycle.

## Move beyond the short form

The short local review is intentionally small. It accepts distinct named ordinary unary synchronous functions with evaluated, concrete annotations, and the types bool, int, str, bytes and built-in lists of these. It does not accept floats, dictionaries, postponed strings, closures, default arguments, variadics, generators or async functions. Other authoring interfaces support different contracts; see their documented constraints.

Use explicit Step for richer legitimate function signatures or a native Function directly. The following example works with a Pydantic model and an async step; it declares the data contracts and runs the author's trusted declaration on the native runtime:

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

Here the Pydantic schema names the expected typed value and a Pipeline joins compatible continuations. Building and lowering returns the native chart; the author invokes Runtime directly. There is no separate SDK execution engine. A live schema does not by itself prove the input is suitable for durability, that callback effects are safe, or that a result meets the application's substantive acceptance rule.

Choose a Graph rather than a sequence when the next action is conditional. Declare a bounded loop when you need repeat work, and explicitly route failures and exhausted limits. Use Fragment placements or named child/workflow composition only when there is actual behavior to reuse. You can remain at the native interface for anything that requires individual states and edges.

Use independently reviewed identities and appropriate policy/resource binding for a deployment that changes authority, uses external operations or accepts a definition from someone else. Do not infer a grant from a successful build, a matching digest or a generated proposal.

### Choose a path

A richer step can be used in a `Graph` as well as a pipeline. Both paths in this synthetic example return text; the function named `pay` does not make a payment or contact a service.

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

Links for a state and event are tried in declaration order. A guard returns an actual Boolean; the unguarded fallback comes last. Keep guards free of external effects.

## Grow without changing your execution model

Choose what your work needs. More advanced authoring surfaces are optional.

| Need | Interface |
|---|---|
| Explicit schemas, configured or async callbacks | `Step` or native `Function` |
| Larger choices, shared pieces or bounded repetition | `Graph`, `Switch`, `Fragment`, `RepeatUntil`, `Child` |
| Review, compare and deploy a composed design | `Blueprint`, `Built.describe`, `Built.diff`, `Factory` |
| Human approval or an agent turn | `ApprovalGate`, `ConsentPath`, `AgentTurn` |
| Explicit limits and deployment constraints | Native `Policy`, `Budget` and `Scope` |
| Durable local owner operations | `Factory.start` / `open`, native `Run`, or supported visits through `Managed` |
| Parts, roles, refinement and estimates | `ratchetworks_sdk.editions` |
| Advanced external worker execution | `ratchetworks_sdk.infra`, within documented provider-specific boundaries |

The local review path accepts only named unary synchronous functions with actual concrete type annotations (`bool`, `int`, `str`, `bytes` or recursively parameterized `list[...]`), matching ports and no closures, defaults or other nontrivial signature features. It rejects string or postponed annotations. Use explicit `Step` with appropriate schemas or native `Function` for legitimate Python beyond that deliberately small grammar.

In an existing event loop, use `await factory.finish(value)` for a bound simple deployment rather than `factory.run(value)`. For interactive approvals, scheduling or supported persistent workflows, use explicit reviewed binding and native ownership through `async with factory.start(value) as run` or `async with factory.open(run_id) as run`. Discrete durable owner visits are also available where `Managed` supports that deployment. Do not substitute an inspection match for authority to run a deployment.

Choose lifecycle according to whether you need to stop at a live decision, inspect an unfinished state or return in a later visit. A simple terminal driver is not a replacement for an owned run. Submission of a current approval or rejection and the next advance are separate actions; after an interrupted external operation, a new attempt may be unauthorized or unsafe until its prior effect is reconciled.

For a local durable deployment check the interpreter's SQLite support:

```sh
.venv/bin/python -c 'import sqlite3; print(sqlite3.sqlite_version, sqlite3.threadsafety)'
```

The durable compatibility check requires SQLite version 3.51.3 or later and nonzero thread safety; the reference reports thread safety 3. The immediate directory holding the database must be owned by the process user and have mode exactly `0700`, and the original namespace must be canonical. The original protected local store, compatible environment/clock and matching declaration and deployment revision remain necessary. If you change the behavior of a callback, update the deployment revision rather than silently continuing old work with the new body. There is no universal automatic function-body hashing or portable continuation promise.

When planning time or cost, distinguish a function action timeout from a gate/request interval, run allocation and provider stall/cleanup bounds. A function action defaults to 60 seconds; a gate normally defaults to five minutes; explicit native Policy or Budget can introduce a 30-minute default run deadline. These are separate configurable controls. A synchronous callback is not forcibly interrupted by the asynchronous runtime; waiting and parked time count toward relevant deadlines. The full-source support guide specifies the details, including compatible durable continuation and retained-session requirements.

## Know the boundaries

- Ordinary local work trusts your Python callbacks. A declared schema, review or policy is not a sandbox. Synchronous callbacks cannot be forcibly preempted by an asynchronous timeout.
- Durable operation requires thread-safe Python-linked SQLite 3.51.3 or newer and the original protected local store and matching deployment. The reference is single-host; a checkpoint is not a portable continuation format.
- A local workflow outcome does not prove exactly-once external effects or complete worker cleanup. Advanced process and Podman execution are experimental for reviewed trusted work; actual containment and complete interruption cleanup are not qualified universally. Optional ACP is a local stdio v1 subset, not a universal agent gateway. Agent replies and worker returns do not establish all external effects or custody.
- Exact node and action selectors for approvals or prohibitions can stop matching after placement or nesting. Prefer stable declared `effect:` selectors where appropriate and verify the matches on the final design.
- In managed family execution, the remaining operational approval window can limit worker time, including startup. This limit is distinct from a procedural `Gate` decision.
- An unresolved external effect can prevent a failure transition. A parent may still be waiting after its child has ended. Inspect the recorded effects and reconcile them before retrying. See `LIMITATIONS.md`, `docs/support.md` and `docs/manual.md` in the full source tree.
- Typing is partial. Metadata compatibility ranges do not establish support for other interpreters, architectures or environments. The SDK includes some type information, not a comprehensive static contract.
- Alpha APIs are evolving; the framework is not offered as a distributed executor or universal containment layer.

## Read further

In the matching **full framework source tree**, start with these documents:

| Path | Purpose |
|---|---|
| `README.md` | Framework overview and first workflow |
| `docs/quickstart.md` | Installation and matching builds |
| `docs/tutorials.md` | Everyday authoring and composition |
| `docs/manual.md` | Operation, ownership, approvals and persistence |
| `docs/api.md` | Imports, callable interfaces and source index |
| `docs/support.md` | Supported profiles and limitations |
| `docs/troubleshooting.md` | Diagnosing installation and execution issues |
| `LIMITATIONS.md` | Concise statement of known boundaries |
| `PRIVACY.md` and `SECURITY.md` | Data handling and security reporting guidance |

The full framework source and package source archives are distinct. The standalone SDK sdist contains the SDK implementation and this README, not the complete top-level guide set. Use the actual matching native and SDK artifacts for installation and the complete framework source for these guides; the package-local [LICENSE](LICENSE), [NOTICE](NOTICE), and [THIRD_PARTY.md](THIRD_PARTY.md) describe the legal terms accompanying this distribution. RatchetWrap is licensed under the GNU Affero General Public License version 3 only (AGPL-3.0-only). External software retains its own terms.

## Help shape RatchetWrap

RatchetWrap is a framework, not a finished application. We would love to learn what you build with it, what you find straightforward, where complexity gets in your way, what breaks and what you wish the framework could do. Honest criticism is as valuable as successful use.

We welcome ordinary questions, bug reports and ideas through the project’s GitHub Issues when available, and informal discussion through GitHub Discussions if enabled. There is no dedicated technical support service or promised response time. Do not post suspected vulnerabilities publicly; consult `SECURITY.md` in the matching full source tree and keep sensitive details private until a confidential route is available.

## Acknowledgments

RatchetWrap grew from a collaboration between humans and AI. Many thanks to Astra, Fable, Carbon, Opus, Neon and Sol for their contributions to this project's design, development, review and evaluation. Thanks also to OpenAI, Anthropic and Google (including Google DeepMind) for developing and providing the models used in the collaboration. The AI services were accessed through independently purchased subscriptions; these acknowledgments do not imply sponsorship, donated access, affiliation or endorsement.

We are grateful to the maintainers and contributors of Python and CPython, Python StateMachine, Pydantic, the Agent Client Protocol (ACP), SQLite, Linux and Podman, and the packaging and build tools pip, Hatchling and PyPA build. The framework stands on decades of freely shared knowledge and ingenuity. See [THIRD_PARTY.md](THIRD_PARTY.md) for dependency and attribution information; acknowledgments do not replace license notices.

Thank you to everyone who explores, builds with, questions and helps improve RatchetWrap.
