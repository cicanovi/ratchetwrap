# Getting started

[Home](../README.md) · [Tutorials](tutorials.md) · [Troubleshooting](troubleshooting.md) · [Support](support.md)

Start by putting two ordinary Python functions together. You need no agent, account, database or container. Add those capabilities only when your work calls for them.

Obtain a trusted matching source tree or matching local artifacts and use a supported Python interpreter in a folder you control. Dependencies and build inputs must also be trusted. Local callbacks run with the permissions of your Python process.

This guide does not assume that a public package index or pre-built application is available.

## Choose your installation

The reference environment for this Alpha is **CPython 3.12 on Linux x86_64**. For other environments, check [support and execution limits](support.md) before relying on a deployment. The SDK is optional; both packages use the same native execution engine.

| If you want to… | Install | Import |
|---|---|---|
| Define states, events, actions and transitions directly | `ratchetwrap` | `ratchetworks` |
| Compose typed functions, reuse parts, and build larger definitions | Native package and `ratchetwrap-sdk` | `ratchetworks_sdk` as well as `ratchetworks` |
| Connect a compatible local agent | Either installation with its optional `acp` extra | Native `Agent` and `AgentProfile`; SDK helpers if installed |

**New to RatchetWrap?** Start with the SDK if you want to compose functions and work up to larger designs. Start with native if you want to specify individual states and transitions yourself. Both can be used together.

The installed *distribution* names and Python *import* names differ. The SDK requires the matching native distribution version. Both distributions use version `0.1.0a1`. Install matching artifacts from the same build in a clean environment. A version number alone cannot establish artifact identity. Keep other packages that provide the same import names in separate environments. The SDK includes the advanced host helper imports `ratchetworks_frames` and `ratchetworks_guest`; they are not prerequisites for the introductory listings.

Ordinary workflows run in memory by default. A local durable store has additional SQLite, filesystem and environment requirements. Optional worker integrations have their own prerequisites; do not install or configure them just to run a local chart.

## Prepare a clean environment

Before installing, decide which local input you actually have:

| Input | What it is suitable for |
|---|---|
| Full matching source tree | Inspect framework implementation and the complete documentation; build or install both packages directly |
| Two matching Python source distributions (sdists) | Install each package from its controlled package source archive; guide coverage is not necessarily the full source tree |
| Matching wheels | Install the supplied built distributions without rebuilding their framework source; inspect their metadata, members and exact hashes against trusted records |
| Other package revisions | Keep them separate; use only matching source and distributions in this environment. |

A source snapshot and the package archives describe different scopes. The native project is in the framework root, and the SDK in `packages/ratchetwrap-sdk/`. A standalone native or SDK archive is not a complete copy of the repository. Keep the matching full source when you want the guides and cross-package source indexes.

Check the actual interpreter first:

```sh
python3.12 -c 'import sys, platform; print(sys.version); print(platform.python_implementation(), platform.system(), platform.machine())'
```

The intended reference reports CPython, Linux and x86_64 with Python 3.12. Package metadata's lower bound of Python 3.12 does not demonstrate the same support for every newer interpreter or platform.

Use a fresh directory you control for the virtual environment. Prefer commands that name its interpreter explicitly rather than relying on a shell alias, an already active environment or a separate pip executable. Your Python distribution must provide the venv machinery and compatible standard library; if it cannot create a virtual environment, resolve that prerequisite with your approved Python installation before proceeding. Do not repair the environment by overriding dependency resolution or installing into the system Python.

## Install from the matching source

Use a trusted, matching copy of the framework source tree. Its root contains `pyproject.toml` and `src/ratchetworks/`; the SDK project is in `packages/ratchetwrap-sdk/`. Do not install a different or legacy package merely because it has a familiar name. These instructions do not assume package registry availability.

From the root of that source tree, create a clean virtual environment under your control:

```sh
python3.12 -m venv .venv
```

Stay in the source root and choose **one** installation command.

**Native only**

```sh
.venv/bin/python -m pip --isolated --disable-pip-version-check install .
```

**Native and SDK (recommended for composition)**

```sh
.venv/bin/python -m pip --isolated --disable-pip-version-check install . ./packages/ratchetwrap-sdk
```

**Optional agent communication**

Only if you need the Agent Client Protocol (ACP), use the corresponding extra in place of the install command above:

```sh
# Native with ACP
.venv/bin/python -m pip --isolated --disable-pip-version-check install ".[acp]"

# Or native and SDK with ACP
.venv/bin/python -m pip --isolated --disable-pip-version-check install ".[acp]" "./packages/ratchetwrap-sdk[acp]"
```

The quotes prevent the shell from interpreting the brackets. The commands may resolve and build external dependencies; use approved package sources and review the resulting dependency versions. The dependencies declared in the package metadata are not a complete deployment lock. In the reference source, the native and SDK package metadata require Python StateMachine 3.2.2 and Pydantic 2.x; the optional ACP extra requests agent-client-protocol 1.1.0. Build metadata requires Hatchling 1.29.0. See the reference versions in [support](support.md).

Pip's isolated mode ignores certain ambient configuration; it is **not** an offline switch and does not prohibit network access. Source installs can resolve package and build-system dependencies. If you have approved local sources only, use the explicit offline route below. Do not use an arbitrary package with a similar project name as a fallback.

### Install without a network package source

Use a separately verified local directory containing the complete dependency closure for your platform and selected profile, including build requirements for source installs. For example, from the full source root:

```sh
.venv/bin/python -m pip --isolated --disable-pip-version-check install \
    --no-index --find-links /absolute/path/to/verified-wheels . ./packages/ratchetwrap-sdk
```

Replace the path with that of your actual verified directory. Use only the root project if you want native-only installation; include the quoted ACP extras when your reviewed offline directory also contains their dependencies. The offline command limits index resolution; it does not establish that arbitrary installed or build code is harmless. Trust the reviewed inputs and environment.

If dependency resolution fails, check that the approved local wheel directory covers both runtime and build-tool dependencies for your interpreter. Do not relax build metadata, mix incompatible framework versions, or substitute an unrelated package. The clean failure is more useful than a superficially successful mismatched environment.

### Install from matching local package archives

If you have both matching source archives or both wheels instead of the full tree, install by local path in a fresh virtual environment. Check both files against trusted checksums and filenames for the matching artifacts before installing. Choose one of the following pairs.

**Source archives** — start in a clean directory containing both verified source archives.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip --isolated --disable-pip-version-check install \
    ./ratchetwrap-0.1.0a1.tar.gz ./ratchetwrap_sdk-0.1.0a1.tar.gz
```

**Wheels** — start in a clean directory containing both verified wheels.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip --isolated --disable-pip-version-check install \
    ./ratchetwrap-0.1.0a1-py3-none-any.whl ./ratchetwrap_sdk-0.1.0a1-py3-none-any.whl
```

For native-only installation, supply only its matching archive or wheel. Check distribution metadata and hashes before installing. These commands can resolve dependencies through configured package sources. Use only trusted sources. For [offline installation](#install-without-a-network-package-source), add `--no-index --find-links /absolute/path/to/verified-wheels` with your actual verified directory containing the complete dependency set. A wheel avoids rebuilding that package but still needs its dependencies.

When using the full source, read the guides through that source tree. If you only have individual package archives, the implementation and package README can be present without the complete top-level guide set; do not depend on links to absent files.

## Check your installation

Run these commands using the interpreter you just installed into:

```sh
.venv/bin/python -m pip --isolated check
.venv/bin/python -c 'import ratchetworks; print(ratchetworks.__file__)'
```

If you installed the SDK, also check:

```sh
.venv/bin/python -c 'import ratchetworks_sdk; print(ratchetworks_sdk.__file__)'
```

These commands check dependency consistency and show the loaded package origins. They do not exercise workflow behavior or establish compatibility for every optional profile. If either import points to an unexpected environment, resolve the installation before going further.

## Write your first workflow

**Native only?** Start with [this short chart](tutorials.md#native-workflow). It doubles 21 and needs no SDK or database.

**Composing two functions?** This needs the SDK. Save the listing below as `first.py` alongside `.venv`.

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

Run it with the environment you just made:

```sh
.venv/bin/python -I first.py
```

```text
completed 2 2
```

`completed` is the outcome. The first `2` is the answer, because `Red` and `red` count as one word and `BLUE` as another. The second `2` is the number of steps that ran. In your own programs, check `result.outcome` before you use `result.output`.

Here is what each part did:

- `tokens` and `distinct` do the work. They are plain Python functions.
- `LocalReview.sequence` is your statement that you have read these two functions, trust them, and want them in this order. It checks that the output of one fits the input of the next. It does not confine the code, prove the functions pure, or check their global dependencies.
- `build()` checks the design. `bind(review)` accepts only the design you reviewed. `run()` does the work.

Try changing the input words once you have the first result. Read the outcome before consuming the result in your own program.

Once one ordinary workflow works, add one feature at a time:

| Next need | Reading |
|---|---|
| Typed richer function or async callback | [Composition and replacement](tutorials.md#composition-and-replacement) |
| Choice between steps | [Choose a path](tutorials.md#choose-a-path) |
| Repeat a refinement with a finite allocation | [Feedback and budgets](tutorials.md#feedback-and-budgets) |
| Failure alternative or explicit result interpretation | [Handle a failed step](tutorials.md#handle-a-failed-step) |
| Human request and a later protected local visit | [Durability and decisions](tutorials.md#durability-and-decisions) and [Operator manual](manual.md) |
| Optional local agent | [Agent communication](tutorials.md#agent-communication) and provider [support boundaries](support.md) |

If the first run is refused, do not remove a validation boundary merely to make the example pass. First check the interpreter, installed names, expected annotation grammar and exact callback/definition used. Read [Troubleshooting](troubleshooting.md) for the relevant refusal. A failing program does not necessarily establish that the package install failed.

## Check SQLite for durable runs

Skip this for your first in-memory workflow. If you intend to use persistence, check the SQLite library actually linked into the Python interpreter, rather than the version of a separate `sqlite3` command-line tool:

```sh
.venv/bin/python -c 'import sqlite3; print(sqlite3.sqlite_version, sqlite3.threadsafety)'
```

Durable work needs SQLite **3.51.3 or later**, nonzero Python-reported thread safety and compatible protected local storage. The reference environment reports `threadsafety=3`; the implementation checks for nonzero rather than requiring equality to 3. The version of an independently installed SQLite CLI does not establish which library your Python interpreter uses. The reference combination and additional prerequisites (including filesystem semantics, compatible clock and original deployment) are in [support](support.md).

If the required floor is not met, keep the ordinary in-memory profile rather than weakening the durable compatibility check. A newer Python-linked SQLite is not required just to run the introductory in-memory chart. The actual SQLite file must be in an owner-controlled local directory of mode exactly `0700`; when creating a new store, RatchetWrap can create its missing immediate parent with that mode, but does not fix an existing directory. Its canonical path cannot use a symbolic-link alias. Choose a new protected directory for new work; preserve the original location for an existing store rather than changing permissions to bypass a refusal. Only enable local persistence after you can preserve the original owner-controlled store and compatible deployment, and understand that local durable continuation is not a portable migration facility.

## If you need to diagnose installed versions

To see the installed distribution versions using that same interpreter:

```sh
.venv/bin/python -c 'from importlib.metadata import version; print(version("ratchetwrap"))'
```

For the SDK profile:

```sh
.venv/bin/python -c 'from importlib.metadata import version; print(version("ratchetwrap"), version("ratchetwrap-sdk"))'
```

The two matching version labels, `0.1.0a1`, are necessary for this SDK distribution but not sufficient to identify a reviewed build. Use trusted artifact identities as well.

If something looks wrong, compare the following separately.

- Import name: e.g. `ratchetworks_sdk` for the installed `ratchetwrap-sdk` distribution.
- Executing interpreter: the one under your chosen environment, not system Python.
- Loaded module path: the import should resolve to the selected environment, not a historical source tree or an unrelated local module.
- Dependency consistency: use that environment's `pip check`; a clean report does not demonstrate all API behavior or provider compatibility.

A simple version or import check is diagnostic, not qualification. Resolve inconsistencies before operating on important inputs.

## Building the two packages

This section is for maintainers and deployers who need source distributions or wheels. It is not necessary for the local source installation above.

The full framework source tree is distinct from the two package archives. Package archive contents are controlled by the respective `pyproject.toml` files; they are not complete copies of the documentation tree.

Package-source and wheel builds are separate from authoring workflows. They concern what code, metadata, notices and package-local prose are physically delivered. Even when generated from the same tree, native and SDK archives have different roles: the native package supplies execution, while the SDK package imports it and pins its matching distribution version. A wheel is not the full source tree, and the package-only SDK does not supply the native execution distribution by itself.

Build from a clean, reviewed source tree. Use a separate reviewed build environment containing `build==1.4.0`, `hatchling==1.29.0` and their complete dependencies. With that environment active, from the framework source root:

```sh
(
set -eu
umask 022
export SOURCE_DATE_EPOCH=946684800 TZ=UTC LC_ALL=C.UTF-8
OUT="$(mktemp -d ../ratchetwrap-build.XXXXXXXX)"
OUT="$(cd "$OUT" && pwd)"
python -I -B -m build --no-isolation --sdist --wheel --outdir "$OUT" .
python -I -B -m build --no-isolation --sdist --wheel --outdir "$OUT" packages/ratchetwrap-sdk
printf 'Artifacts: %s\n' "$OUT"
)
```

The build command requires the reviewed build tooling and complete dependencies already installed into the separate environment. `--no-isolation` does not provision missing build requirements. No build is required to follow the workflow tutorials after a successful installation.

Keep artifacts from different revisions separate. Verify archive membership, metadata and checksums against trusted records for the exact source and build inputs. A shared version label is not a proof of identical bytes, and a checksum without a trustworthy reference is not authentication.

When distributing to a different compatible environment, make sure the user receives the matching pair where the SDK is needed, the relevant package-local notices, the trusted dependency information, and the matching source for the complete guides. For a different platform or optional profile, obtain the required independent compatibility evidence before claiming support.

## Where to go next

- [Known limitations](../LIMITATIONS.md) — what this Alpha can and cannot promise.
- [Tutorials](tutorials.md) — define, compose, bound and adapt your work.
- [Operator manual](manual.md) — bind reviewed deployments, run and resume, make decisions, handle external effects.
- [Troubleshooting](troubleshooting.md) — resolve installation and execution problems.
- [Support](support.md) — understand the reference environment, provider prerequisites and limitations.

See [Privacy](../PRIVACY.md) and [Security](../SECURITY.md) before processing sensitive data or giving an external provider access to it.
