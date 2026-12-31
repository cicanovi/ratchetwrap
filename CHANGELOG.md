# Changes

[Home](README.md) · [Known limitations](LIMITATIONS.md) · [Support](docs/support.md) · [Troubleshooting](docs/troubleshooting.md)

## 0.1 Alpha — 0.1.0a1

RatchetWrap 0.1.0a1 is the first framework-only Alpha. This page describes the matching framework source and its native and SDK packages.

### Framework

- **Native workflow engine (`ratchetworks`):** explicit statecharts, typed actions, transitions, guards, outcomes, policy and approval, budget conservation, dependency scheduling, bounded generated definitions and protected single-host durable local execution (`SQLiteStore`). Author-facing state names remain exact strings while the pinned statechart integration separates internal state values from its reserved attributes.
- **Composition SDK (`ratchetworks_sdk`):** higher-level authoring (`Blueprint`, `Pipeline`, `Graph`, `Step`, `LocalReview`), reusable graph/fragment/cell composition, scoped placement, lifecycle and managed operation, review and adaptation, plus optional worker and material interfaces.
- **Communication:** optional local stdio ACP v1 integration through `agent-client-protocol==1.1.0` (the `acp` extra), with a documented, bounded protocol subset.
- **Local storage and recovery:** reviewed deployment compatibility, atomic same-filesystem no-replace publication from private staging, explicit reconciliation and ordered comparable input identity for managed starts. Explicit bound-start repair preserves the distinction between a new and an existing run. Retained evidence supports safe refusal when the authorized state is ambiguous.
- **Managed execution and material custody:** single-pass input capture, shared budget accounting, retained final-use evidence, composed schedule identity and stable material mapping identity that preserves literal false vetoes across equivalent fresh string keys.
- **Worker handoff:** complete private request staging with size, EOF and SHA-256 checked before direct and mounted watcher dispatch; completion is separate from independently established release (supervised routes can report `Unreleased`).

### Authoring and operation

| Surface | What the Alpha exposes |
|---|---|
| Trusted local start | Restricted typed-function selection, reviewed fragment construction and a simple terminal driver. |
| Richer authoring | Explicit native Function/Workflow and SDK Step/Graph interfaces, named reusable structures and controlled lowerings into the same runtime. |
| Decisions and scheduling | Pending exact approval requests, budgeted dispatch, prerequisites and bounded visits. |
| Persistence | Protected local store and original-deployment continuation; explicitly distinguish new start, existing run, inspection and reconciliation. |
| Agent and worker integration | Optional bounded local ACP subset and distinct reviewed worker/material routes, with provider-specific prerequisites and experimental advanced physical assurance. |

The documentation describes progressively richer interfaces, how to choose the appropriate lifecycle, how to interpret a refusal or result, and where the execution boundaries lie. These are the current Alpha interfaces. Not every route fits every workload.

### Distribution

The native distribution is named `ratchetwrap` and imports as `ratchetworks`. The SDK distribution is named `ratchetwrap-sdk` and imports as `ratchetworks_sdk`; advanced SDK helpers retain `ratchetworks_frames` and `ratchetworks_guest`. Install matching versions in a new environment. Do not mix the distributions with earlier installations sharing import paths. Native-only and SDK profiles can optionally add ACP. There is no separate console command or in-place upgrade path; native command-line inspection uses `python -m ratchetworks`.

The source tree contains the framework, package configuration, notices and user documentation. The project's test suite and standalone factory or demonstration applications are not included.

The full source tree contains both projects. The native source archive carries the runtime, root Markdown pages, notices and seven guides. The SDK source archive carries its own source, type stubs, README and notices. Wheels contain installed files and distribution metadata. Verify source and package hashes against a trusted record for the matching build; a version number alone does not identify or authenticate an artifact.

### Compatibility and boundaries

CPython 3.12 on Linux x86_64 is the reference environment. Durable local operation requires suitable protected storage (including database parent and lock directories with exact mode `0700`) and Python-linked SQLite 3.51.3 or newer with nonzero thread safety (`3` in the reviewed reference). Optional local ACP support is bounded; the advanced `Direct`, small `Podman` and `Mounted` worker routes remain **experimental for trusted work only** and no full physical containment or comprehensive interruption-cleanup claim is made. Stable APIs, automatic migration, portable continuation, cross-platform equivalence, universal isolation and exactly-once external effects are not promised. Preserve older runs with their original matching deployment. See [Support](docs/support.md) for detailed prerequisites and limits.

### Guidance for an Alpha upgrade

Start in a clean environment; do not mix legacy distributions with these imports. Preserve source, package identities and existing run/store/deployment records together. Do not assume a new artifact with the same version string can safely resume prior work. Review and revise the explicit `deployment_revision` when trusted callable behavior or deployment authority changes, rather than reusing an old revision to continue changed code. There is no general in-place store migration guarantee. Refer to the [operator manual](docs/manual.md) and [support guide](docs/support.md) before continuing a durable run across an environment change.

See [installation and build guidance](docs/quickstart.md), [license](LICENSE), [NOTICE](NOTICE), and [third-party terms](THIRD_PARTY.md).
