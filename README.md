# RatchetWrap

**Easy, reliable flexibility.**

Build workflows that remain understandable as they grow. Start with ordinary Python functions; compose them into larger systems; introduce decisions, agents, resource controls or persistence when the work calls for them. Keep control of how the work is organized, what may run, and what should happen next.

RatchetWrap is a general-purpose, neuro-symbolic workflow and factory-building framework for Python, built around explicit state machines. Its purpose is not to tell you what to build, but to give you a reliable foundation on which to build it.

**Simple when desired. Sophisticated when needed. Reliable throughout. General by construction.**

**0.1 Alpha** · Python · Reference environment: CPython 3.12 on Linux x86_64

[Quickstart](docs/quickstart.md) · [Tutorials](docs/tutorials.md) · [Architecture](docs/architecture.md) · [API reference](docs/api.md) · [Known limitations](LIMITATIONS.md)

## Why RatchetWrap?

A great deal of useful work is deterministic. Some work requires judgment. Many real workflows contain both: a calculation, a validation step, a decision, an external operation, perhaps a return to an earlier step. As the work becomes more involved, a simple sequence of function calls can turn into an increasingly difficult coordination problem.

RatchetWrap provides a common foundation for that growing complexity.

- **Control flow you can understand.** Declare states, actions, transitions, guards and outcomes. Follow branches and feedback loops without hiding the decisions that connect them.
- **Composition you can reuse.** Build smaller parts, assemble them into larger workflows, place them more than once, and change a selected component without rewriting the entire design.
- **Judgment where it is useful.** Combine deterministic Python, human decisions and compatible AI agents. A participant can supply information or a proposal; the workflow still determines what can happen next.
- **Governance when it matters.** Apply permissions, approvals, resource limits and explicit execution contracts. Creating a composed or generated child does not itself issue a new grant. Approval and prohibition rules match exact selectors; placement or nesting can change what matches. Check the effective rules on the final design; see [Known limitations](LIMITATIONS.md).
- **Continuity for work that outlives a process.** Where supported, use an explicitly configured local durable deployment to park, inspect and resume work without pretending uncertain external effects are known.
- **Room to grow.** Begin with native statecharts or higher-level SDK composition, introduce dependency scheduling and controlled dynamic definitions as needed, and retain access to the native workflow underneath.

This is what **neuro-symbolic** means in RatchetWrap: symbolic structure determines control and authority, while neural systems may contribute reasoning or content through explicit interfaces. The state machine controls what may happen next. AI participation is optional: it can supply a proposal, judgment or content through explicit interfaces. An entirely deterministic workflow works just as well. If a deterministic function is enough, use the function.

A factory, in this context, is a workflow paired with the reviewed rules and resources for running it. It can be small and local, or become a reusable part of a more sophisticated system. RatchetWrap is the framework for building those factories, not a collection of predetermined applications.

## Your first workflow

The SDK is designed to make ordinary local work approachable. Here are two typed functions: one normalizes words and the other counts the distinct values.

From a full source tree, [install both packages](#installation) first, then save the listing as `words.py`. It uses evaluated annotations on Python 3.12. See the [Quickstart](docs/quickstart.md) for source, wheel, native-only and offline installation.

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

Run `.venv/bin/python -I words.py` from your working directory. Expected output:

```text
completed 2 2
```

There are two distinct words and two executed steps. In application code, check `result.outcome` before using `result.output`. There is no model call, account, database setup, container or separate application to install.

Notice the three things we expressed:

1. The functions say **what the work does**.
2. The blueprint describes **how the work is connected**.
3. The binding describes **what reviewed deployment may actually run**.

For this narrow local profile, the review selects the exact ordinary functions and the matching typed sequence. `review.fragment()` expresses that selected composition without requiring a second listing of the same functions. In a deployment where one person supplies a design and another independently reviews it, make that separation explicit instead of treating the author's own selection as independent approval.

The functions execute as trusted Python in your process; this is not a sandbox. Review what the chosen functions and their dependencies can access. The convenience interface deliberately accepts a restricted grammar of named unary synchronous functions with concrete annotations (`bool`, `int`, `str`, `bytes` and compatible nested built-in lists). For different signatures, async work, richer schemas, custom resources or policies, use explicit SDK components or the native API. See the [usage guide](docs/tutorials.md).

If you are already inside an event loop, the same eligible simple binding can use `await factory.finish(value)` instead of `factory.run(value)`. Interactive decisions, schedules and durable work need the appropriate explicit ownership interface rather than the convenience terminal driver.

The value of this approach grows as the work grows. A branch can express alternatives. A cycle can express review and revision. A plan can express prerequisites. A child can encapsulate a reusable unit. The framework helps preserve the relationship between those declarations and their execution.

## Installation

Start in a clean Python environment with a trusted copy of the matching RatchetWrap framework source. The 0.1 Alpha reference environment is CPython 3.12 on Linux x86_64. The full source root contains both the native `pyproject.toml` and `packages/ratchetwrap-sdk/`.

From the source root:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip --isolated --disable-pip-version-check install . ./packages/ratchetwrap-sdk
.venv/bin/python -m pip --isolated check
```

Use your approved package source for external dependencies. Pip isolated mode is not offline mode: installation can still resolve dependencies through available package sources. For an offline installation, provide the matching trusted local wheelhouse with all runtime and build dependencies, as described in the quickstart. If you have the two matching source archives or wheels instead of the full tree, follow the archive-installation steps in the [quickstart](docs/quickstart.md). For native-only installation, install just `.` or the matching native archive instead. Optional Agent Client Protocol (ACP) support is available through the package's `acp` extra. Ordinary local execution does not require an agent provider.

See the [installation guide](docs/quickstart.md) for supported profiles, clean environments, offline dependencies and package builds. These source-based instructions do not assume that a public package index or release download is available.

### Native or SDK?

| Distribution | Python imports | Choose this when… |
|---|---|---|
| `ratchetwrap==0.1.0a1` | `ratchetworks` | You want to work directly with explicit statecharts, actions, guards, policies, budgets and the runtime. |
| `ratchetwrap-sdk==0.1.0a1` | `ratchetworks_sdk` | You want reusable composition, higher-level authoring and lifecycle interfaces, with native access underneath. |
| Worker helpers (included with SDK) | `ratchetworks_frames`, `ratchetworks_guest` | You are authoring compatible advanced execution and worker integrations. |

The distribution names and import names differ. The SDK depends on its matching native version. Use a fresh environment to avoid collisions with other packages that provide the same import names. The native runtime does not require the SDK. Both paths use the same underlying execution and governance system.

## What you can build

RatchetWrap is not tied to a particular industry, model or kind of output. Useful workflows can organize data transformation, calculations and validation; orchestrate research or knowledge work; require an explicit human decision before a sensitive operation; coordinate agents that propose and critique; or combine independent tasks into a larger reusable process. A single application may need all of these, or just two ordinary functions.

Common patterns include:

| Work pattern | What the framework helps express |
|---|---|
| Transform and validate data | Typed interfaces, deterministic operations, explicit rejection and alternatives. |
| Iterative work that improves a result | Inspectable feedback loops, assessment, revision and a defined stopping condition. |
| Dependent or independent pieces of work | Prerequisites, permitted routes, selection and bounded scheduling visits; a selected task can itself be a workflow. |
| Human-in-the-loop automation | Pending approval with an exact subject, authorized decision, and controlled continuation rather than an improvised prompt-to-action shortcut. |
| AI-assisted problem solving | Compatible local agents propose information or content; application validation and symbolic control determine the next step. |
| Modular systems | Named units, repeated placement, nested composition and reviewed substitutions; reuse does not automatically grant extra authority or resources. |
| Longer local processes | Explicit run ownership, protected durable state and compatible continuation when the work outlives a process. |

These are workflow patterns, not supplied applications. RatchetWrap does not manufacture a correct solution to a domain problem merely because the work is represented as a graph. You provide the methods, data, applicable rules, resources and criteria for acceptable results.

## One foundation, many ways to build

You don't have to adopt every abstraction before doing useful work.

| When you need… | RatchetWrap gives you… |
|---|---|
| A few deterministic operations | Typed functions, explicit native actions or a simple SDK pipeline. |
| Branches and feedback | Guards, states, events, cycles and meaningful terminal outcomes. |
| Reusable subworkflows | Graphs, fragments, scoped placement and composition of smaller definitions. |
| Independent tasks with prerequisites | Dependency plans, bounded visits and evidence-aware scheduling alongside statecharts. |
| Human or AI input | Explicit participant interfaces, decisions, validation and supported ACP communication. |
| Longer-lived local work | Reviewed deployment identity, budgets, local durable state, inspection and controlled continuation. |
| Work that changes structure | Registered components, bounded generation and explicitly controlled adaptation. |
| External operations | Optional worker, material and provider interfaces with route-specific controls and limitations. |

Different levels of authoring are choices, not separate execution engines. An SDK definition can lower into a native workflow; more specialized work can use native escape hatches. Read [Architecture](docs/architecture.md) to see how the parts fit together, and [Support](docs/support.md) before depending on an advanced profile.

## How the pieces fit together

The core concept is a distinction between **describing the work**, **admitting the work**, and **observing what actually happened**.

```text
  authored functions, graphs, statecharts and reviewed configuration
                              |
                       approved binding
                              |
                 native state-machine runtime
                 /          |            \
        declared control   permissions     limits
                 \          |            /
                   selected admitted action
                     /         |          \
                 Python      person       agent or worker
                     \         |          /
                        returned evidence
                              |
                  validation and transition
```

This is a conceptual map, not an independent execution protocol. The native runtime owns declared progression, policy decisions and resource accounting. The SDK helps express, inspect and assemble definitions; there is not a separate SDK state-machine engine. The participant or operation contributes a result under the selected deployment. A result is not automatically authority, proof of an external effect or proof that a resource has been released.

This separation matters when the path stops being linear. You can introduce a proposed correction and route it through validation. You can replace a previously reviewed part and compare the resulting definition before authorizing a deployment. You can let a task become eligible after prerequisite evidence is accepted. You can require a decision at the point a consequential operation would otherwise enter. The application still supplies the criteria. Composition and generation add no grant on their own, but transformed names can change which approval or prohibition selectors match. Check the effective rules against the final design.

### Adding complexity only where needed

- For a one-shot calculation, learn just the first workflow or the native equivalent.
- For more than one possible route, use an explicit guard or a reviewed local branch. For repeated work, name the stopping criterion and allocation.
- For a reusable unit, make the interfaces and adverse exits meaningful; place it in a containing definition and inspect the whole structure before binding.
- For larger independent tasks, express the prerequisites and allowable task routes instead of building an accidental scheduler into a callback.
- For work that must wait for a person or survive a process visit, choose the correct run lifecycle and, if needed, an appropriate local durable store.
- For external judgment or operations, select an appropriately reviewed provider, preserve authority boundaries, and inspect effect and custody separately from the returned result.

In each case, the smaller capabilities are still available; there is no obligation to turn ordinary computations into complex systems.

## Documentation

| If you want to… | Start here |
|---|---|
| Install RatchetWrap, choose native or SDK, and run a first program | [Quickstart](docs/quickstart.md) |
| Learn the APIs incrementally and compose your own workflows | [Tutorials](docs/tutorials.md) |
| Understand the architecture, lifecycle and trust boundaries | [Architecture](docs/architecture.md) |
| Operate a workflow, constrain resources, authorize decisions or recover safely | [Operator manual](docs/manual.md) |
| Find a type, method, parameter or underlying definition | [API reference and source index](docs/api.md) |
| Diagnose installation, definition, budget, storage or provider problems | [Troubleshooting](docs/troubleshooting.md) |
| Understand supported environments, known limits and advanced execution profiles | [Known limitations](LIMITATIONS.md) · [Detailed support](docs/support.md) |
| Explore possible future directions or contribute ideas | [Roadmap](ROADMAP.md) · [Contributing](CONTRIBUTING.md) |

If reading an installed package description, open the matching full source tree or native source archive for the guides linked here.

The source tree contains the framework, packaging metadata and user documentation. Standalone factory applications and demonstrations are not required to use RatchetWrap; the short listings in these guides show how to construct your own. Individual wheels and source distributions contain their declared package members, so use the matching full source tree for the complete two-project view, including SDK-source cross-references. See [Quickstart](docs/quickstart.md) for archive-specific installation and the difference between a snapshot, an sdist and a wheel.

### Suggested reading paths

- **First 15 minutes:** [Quickstart](docs/quickstart.md), the first workflow above, and the first part of [Tutorials](docs/tutorials.md).
- **Building a more involved definition:** [Tutorials](docs/tutorials.md), [Architecture](docs/architecture.md) and the relevant [API reference](docs/api.md).
- **Operating something that must wait, resume or access resources:** [Operator manual](docs/manual.md), [Supported profiles](docs/support.md), [Privacy](PRIVACY.md) and [Troubleshooting](docs/troubleshooting.md).

You do not need to read the full API reference before writing a working local program. It is there to consult when the next capability makes a difference.

## What Alpha means

RatchetWrap is an early-stage framework, not a promise that every possible application or execution environment has been qualified.

The initial reference environment is single-host Linux x86_64 with CPython 3.12. Local durable work requires compatible Python-linked SQLite 3.51.3 or later with nonzero thread safety and a protected local deployment; the SQLite store’s immediate parent directory must be owner-private, mode exactly `0700`. See the support guide for the full prerequisites. Optional ACP supports a bounded local stdio v1 subset. Advanced external worker and container integrations are experimental for trusted workloads only; actual physical enforcement, containment, custody and cleanup depend on the selected provider and host and are not comprehensively established. We do not claim universal isolation, distributed execution, portable continuation or exactly-once external effects. Typed validation, review and policy do not protect your process from arbitrary trusted callbacks that exercise ambient privileges. That boundary is important before running unfamiliar code or disclosing data.

Interfaces and ergonomics may evolve. Some advanced routes are available for exploration but do not have the same evidence as the ordinary trusted local profile. See [Known limitations](LIMITATIONS.md) and the more precise [Support guide](docs/support.md). Please read [Privacy](PRIVACY.md) and [Security](SECURITY.md) before processing sensitive data or configuring a provider.

## Help shape RatchetWrap

The ambition is to create a framework that makes more kinds of work possible without making the work harder than it needs to be.

We would love to hear what you build, what feels natural, what is unnecessarily difficult, where RatchetWrap does not yet fit your needs, and what you think a framework like this could become. Your application does not need to be large or sophisticated to teach us something valuable.

We have ideas for the future: simpler authoring, stronger composability, practical interoperability, richer observability, larger-scale persistence, reusable components and more flexible execution. None is a promise of a particular release. We are equally interested in directions we haven't anticipated.

See [Contributing](CONTRIBUTING.md) for the kinds of feedback and small, useful improvements we welcome. Use the project’s GitHub Issues, when available, for ordinary questions, bug reports and ideas. If GitHub Discussions is enabled, informal discussion is welcome there as well. Please share sanitized reports, not private application data or credentials. For suspected vulnerabilities, follow [SECURITY.md](SECURITY.md) and keep sensitive details out of public channels. There is no dedicated technical support service or promised response time.

## Acknowledgments

RatchetWrap grew from a collaboration between humans and AI. We are deeply grateful to **Astra, Fable, Carbon, Opus, Neon and Sol** for their contributions to the design, development, review and evaluation of this framework. Thanks to OpenAI, Anthropic and Google (including Google DeepMind) for developing and making available the AI models used in that collaboration. AI services were accessed through independently purchased subscriptions; acknowledgments do not imply sponsorship, donated access, affiliation or endorsement.

We are equally grateful to the maintainers and contributors of Python and CPython, Python StateMachine, Pydantic, the Agent Client Protocol, SQLite, Linux, and Podman, as well as packaging and build tools including pip, Hatchling and PyPA build. RatchetWrap stands on decades of collective ingenuity and freely shared knowledge. We hope it becomes a meaningful contribution to that shared technological foundation.

And many thanks to everyone who takes the time to explore, question, build with and help improve RatchetWrap.

## Terms and source

[License](LICENSE) · [NOTICE](NOTICE) · [Third-party terms and corresponding source](THIRD_PARTY.md) · [Changes](CHANGELOG.md) · [Privacy](PRIVACY.md) · [Security](SECURITY.md)

RatchetWrap is licensed under the GNU Affero General Public License version 3 only (AGPL-3.0-only). External software retains its own terms. Use matching source and artifacts; acknowledgments do not replace license notices. See [Security](SECURITY.md) for confidential reporting guidance.
