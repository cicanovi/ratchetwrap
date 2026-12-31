# Support and execution limits

[Home](../README.md) · [Known limitations](../LIMITATIONS.md) · [Quickstart](quickstart.md) · [Operator manual](manual.md) · [Troubleshooting](troubleshooting.md)

RatchetWrap 0.1 Alpha targets CPython 3.12 on a single Linux x86_64 host. Start with the native runtime or simple SDK in memory when that fits your workload. Add durable local storage, bounded agent communication or supervised external execution only when the work requires them.

A Python wheel tag alone cannot establish support for an operating system, SQLite build, kernel feature or external provider. This page is the canonical reference for the Alpha support profile, implemented runtime limits, experimental routes and the limits of available evidence. It is not a guarantee of the behavior of every deployment.

**On this page:** [Compatibility by surface](#what-the-profiles-cover) · [Execution routes](#choose-an-execution-route) · [Agent communication](#agent-communication) · [Operational evidence](#operational-evidence) · [Time and decision limits](#time-and-decision-limits) · [Local compatibility](#local-compatibility-boundary) · [Limitations](#outside-this-profile)

## What the profiles cover

| Surface | Reference or prerequisite | Boundary |
|---|---|---|
| Native and simple SDK | CPython 3.12 on Linux x86_64. Development reference 3.12.16. `python-statemachine==3.2.2`, Pydantic 2.14.4 and pydantic-core 2.50.5 in the previously reviewed reference environment. | Trusted in-memory work, explicit types, native charts and local composition. Metadata permits Python ≥3.12 and Pydantic ≥2,<3. The package metadata is broader than this reviewed reference; other versions need separate evidence. |
| Composition | Reviewed ports, callbacks, declarations, limits and bindings | Sequences, choices, bounded cycles, plans, nested reuse and controlled child generation. Dynamic changes are limited to declared safe boundaries. |
| Durable work | CPython-linked SQLite ≥3.51.3 with nonzero `sqlite3.threadsafety`. Development reference SQLite 3.55.0 with `threadsafety=3`. Protected local storage with locking, WAL, stable machine and clock identity. | Use the original deployment and store. No migration, multi-host writer or portable continuation contract. |
| Optional ACP | Native or SDK with the `acp` extra (`agent-client-protocol==1.1.0`) | Local stdio v1 subset. A real endpoint needs its own review; compatibility is limited to the documented protocol subset. |
| Worker providers (`Direct`, `Podman`, `Mounted`) | Optional, advanced. See [Execution routes](#choose-an-execution-route). | **Experimental — trusted work only.** Evidence is specific to an operation, provider profile and observed interval. Full interruption cleanup, universal containment and real external-provider custody remain unqualified. |
| Application capsules | Advanced, Linux-specific bootstrap and deployment helpers | **Experimental / advanced.** Require independently authorized runtime, policy, application data and closure. This is separate from installing the framework packages. |

Check the SQLite library linked into the Python interpreter that will open the store, not an independently installed SQLite CLI binary:

```sh
python -c 'import sqlite3; print(sqlite3.sqlite_version, sqlite3.threadsafety)'
```

Require linked SQLite 3.51.3 or newer and nonzero thread safety. The measured reference value is 3, not a requirement of exact equality. In-memory workflows do not need this SQLite floor.

A working local program establishes only the behavior it exercises. Permission refusal, durable compatibility and actual provider behavior are separate questions. No claim of stable Alpha APIs, complete static typing, all-provider compatibility or uniform performance across workloads follows.

### Read the support levels

| Need | Scope of the Alpha claim |
|---|---|
| Ordinary workflow or factory using trusted local Python | The native core and selected SDK composition surfaces use the same runtime; no agent, external worker or container is required. |
| Local durable run with reviewed revision and compatible local filesystem | Uses the documented durable local contract. The linked SQLite requirement and original deployment identity are prerequisites, not adjustable conveniences. |
| Local ACP messages with a compatible peer | Optional bounded v1 stdio subset, separately configured. Protocol compatibility is not evidence of a real external service's effects, isolation or release. |
| External worker and physical container controls | Application-dependent and advanced. Treat Podman/Mounted physical isolation and external-provider custody as experimental and unqualified; capability to configure a route is not certification of confinement or cleanup. |
| Portable recovery, general distributed execution, adversarial isolation or every provider | Outside this Alpha's supported claims. |

Package metadata expresses declared installer requirements. The reference versions describe the reviewed environment, not a claim that another platform, dependency combination or provider behaves identically. A successful import is useful but insufficient: use the matching package artifacts and a clean environment, review your chosen capabilities, and see [installation](quickstart.md) and [operator manual](manual.md).

## Choose an execution route

> **Experimental external worker routes:** `Direct`, small `Podman` and `Mounted` are intended for trusted work only in 0.1 Alpha. The controls described below are not certified sandboxes, a universal containment claim or proof of complete interruption cleanup. Inspect actual preflight, enforcement observations and custody before relying on these routes.

First decide whether the work needs a separate process. Trusted in-process calculations can use the native or simple SDK route without worker infrastructure. For external work, decide who owns cleanup and how an effect will be reconciled.

| Route | Good fit | Do not infer |
|---|---|---|
| Ordinary native or SDK step | Trusted local Python | Isolation from host privileges |
| Elementary worker | A trusted command with bounded input, output and runtime | Process-tree or host-resource containment |
| Owned direct supervision | Reviewed offline commands on a compatible Linux host | Group CPU/RAM quota or complete physical cleanup |
| Small Podman worker | Reviewed local image, stdout-only result | All-provider compatibility or universal release |
| Mounted Podman worker | Explicit material input roles and larger results | Fully established physical limits across interruption cases |

### Compare what the envelope controls

| Question | Local in-process callback | Elementary worker | Owned Direct / small Podman / Mounted |
|---|---|---|---|
| Is host execution trusted? | Yes, callback and imports share process privileges. | Yes, declared worker and its host permissions. | Yes; reviewed executable/image and actual host, engine, roles and mounts remain trust dependencies. |
| What is measured? | Workflow admission, result and declared effect/charge. | Bound request/result, attempt/claim and protocol evidence. | Route-specific lifecycle, resource and transfer observations. |
| Does a time limit physically preempt every possible participant? | No. | Not a general process-tree guarantee. | Route-specific supervision only. Actual stop and release must still be established. |
| Does the route provide universal containment for code of uncertain origin? | No. | No. | No. Physical isolation and provider custody remain experimental/unqualified. |

Choose a route for its real operating contract; do not switch routes solely to make a rejected workload run. The figures below describe implemented controls and configuration. A requested kernel limit or launch argument is not itself evidence of enforcement. Inspect preflight, actual observations and custody for each deployment. The advanced physical routes have limited evidence; they are not general security sandboxes.

### 1. Elementary worker

`ratchetworks_sdk.infra.operations.Worker` describes a trusted literal argument vector. `Operation` associates it with a private root and resource claim. The default executable route uses the current Python with `-I`. Another direct executable requires an independently reviewed SHA-256 and is read for verification with a 64 MiB ceiling.

- Work timeout defaults to 30 seconds. The byte bound defaults to 65,536 and can be at most 131,072. Serialized arguments are limited to 32,768 bytes. The operating system can independently reject a single argument or the complete argument vector and environment.
- Payload travels on stdin. The private result can be stdout or the declared `result` file. A release note is a protocol statement from trusted code. The `Operation.seconds` and `bytes_limit` values belong to the elementary operation, not to a global CPU or process-tree budget. A request, response and local ticket are not proofs of arbitrary writer termination.
- Supply your own host limits where necessary. This route provides no group-wide RAM, CPU, PID, disk, network or descendant-confinement guarantee.

### 2. Owned direct supervision

**Status: experimental — trusted offline work only.**

`ratchetworks_sdk.infra.supervision.Direct` runs reviewed offline commands under a dedicated Linux subreaper. It needs `/proc`, permitted subreaper and seccomp operations, CPU affinity support and loadable `libseccomp.so.2`. The worker filter denies `socket`, `connect`, `bind` and `io_uring_setup`. Continue to trust the executable and its filesystem access.

- The first two available CPUs at most are selected by **affinity**. This restricts placement. There is no two-CPU group quota.
- Each process receives at most 4 GiB of virtual address space, a 32 MiB single-file limit and zero core dump allowance. Existing stricter limits can remain in force. These limits do not reserve physical RAM or impose a combined process-tree memory or PID cap.
- The supervisor checks a 16 MiB log threshold and at least 128 MiB of free disk space. The latter is a free-space guard. It does not bound the output tree. The default progress stall interval is 300 seconds.
- Retain unresolved supervision failures. A process exit alone cannot certify a valid artifact, complete group cleanup or a safe repeat.

**Progress is defined, not inferred from output or CPU use.** `Direct(markers=(), sample="")` has empty progress declarations by default. The watcher starts the stall clock at worker launch; it renews that clock only for distinct recognized marker/sample keys. A worker that writes arbitrary lines or repeats the same marker/sample can be productive yet still trigger the stall guard. With no markers or sample, ordinary output does not renew it. A launch's `started` marker concerns interpretation of a positive exit as a declared rejection; it is not a substitute for the watcher's progress rules. Pair long-running trusted work with truthful, reviewed monotonic progress observations and an appropriate stall interval, rather than treating the absence of chatter as proof of a deadlock. Never manufacture progress simply to bypass a guard. The watcher stages the complete checked request before launch; local staging and cleanup have their own guards.

### 3. Small Podman worker

**Status: experimental — trusted work only; physical isolation and external-provider custody remain unqualified.**

`ratchetworks_sdk.infra.podman.Podman` is a stdout-only worker. Supply a reviewed local image ID, a trusted local rootless engine at `/usr/bin/podman` or `/usr/local/bin/podman`, a private user runtime directory and cgroup v2. No provisioning, pulling, arbitrary mounts or host fallback occurs in this adapter.

- The launch requests 1 CPU of quota, 256 MiB RAM, zero swap, 64 PIDs and 16 MiB at `/tmp`. It selects a read-only root, private namespaces, dropped capabilities, no new privileges and no container network.
- The operation retains its own time and byte limits. Short engine controls have 15-second bounds. Verify image, ticket, container identity, client reaping, removal and absence separately.

### 4. Mounted Podman worker

**Status: experimental — trusted work only; physical isolation and external-provider custody remain unqualified.**

`ratchetworks_sdk.infra.mounted.Mounted` uses explicit role profiles, a dedicated watcher, a trusted preinstalled local rootless engine, a resolved image ID and a compatible guest `python3`. Prepare a private runtime directory and working cgroup v2 controls. The guest preflight checks effective restrictions before application work.

| Control | Envelope |
|---|---|
| Compute | 2 CPUs of quota. 1–8 GiB RAM, default 4. Zero swap. 1–512 PIDs, default 128. |
| Scratch | Temporary filesystems at `/tmp`, `/work` and `/out`, respectively 512, 256 and 256 MiB. Read-only base. |
| Staged directories | Each ordinary declared input target allows up to 512 MiB, 4,096 entries and depth 32 on one mount. Private files and broker socket directories have separate checks. |
| Data | Up to 16 MiB request data. The result limit defaults to 128 MiB and can reach 230 MiB. Completion checks include an 8 MiB stderr ceiling. OS per-argument and combined argv/environment limits are separate; the 16 MiB staged stdin allowance does not permit a 16 MiB argument. |
| Time | 300-second default progress stall interval. Short engine metadata and cleanup controls have 30-second bounds. |
| Access | No image pull or container network. Read-only declared mounts, dropped capabilities and no new privileges. Explicitly mounted broker sockets can still mediate external access. |

For this route, recognized distinct stderr milestones and actual stdout growth across MiB boundaries can renew the progress timer while delivery remains eligible. Repeated messages, an arbitrary log line or process existence alone do not necessarily advance the observed progress. The host stages the complete checked request before watcher entry; guest preflight, client startup, container identity, worker entry, material result and cleanup are different boundaries. A helper failure or absent container ID cannot establish that no external effect occurred.

This route has narrower evidence than its configurable surface. Final physical stop, complete group custody, material boundaries and cleanup across all interruption cases remain unverified. Do not substitute a successful small-worker check or a later empty listing for those observations.

### Custom execution

A native `Function`, a custom `Facility` callback or `ratchetworks_sdk.Scope.physical` can connect an application-owned provider. The workflow can still track a decision, charge or attempt. The caller owns actual isolation, enforcement and release evidence unless the chosen provider explicitly implements them. A custom callback does not inherit the Direct filter or Podman limits. Review the [operator checks](manual.md) before letting such a provider touch data.

## Agent communication

The ACP client supports a bounded v1 stdio path with initialization, configured session behavior, prompts, updates, result handling and permission mediation. Image, audio, embedded context, instructions and close depend on configuration and peer negotiation. The client uses an empty MCP server list. Tools and MCP connections belong to the agent harness. Permission cancellation and the restricted `reject_once` alternative both withhold consent.

### Transport and session bounds

Native `AgentProfile` identifies argv, working directory, trust, scope, and optional communication/transport settings. A launch is not a consequence of declaration alone. The optional `TransportLimits` is a scoped per-binding profile, not a general provider budget. Stock scoped defaults include 1,000,000 response characters, 4,000,000 response bytes, a 120-second startup limit, a 1,800-second absolute lease, a 1-second poll interval, no additional idle limit by default, and a 2-second default for each spawn-join, cancel, close, terminate and kill cleanup stage. Diagnostic byte retention defaults to zero under that profile. Review effective limits and any earlier operation/run bounds; a collection of requested cleanup limits is not certification of process exit. Keyed retained sessions need applicable runtime/deployment authorization and owned run lifecycle. In unscoped compatibility mode, a finite whole-run deadline is required. A reviewed scoped transport can instead apply its own finite lease without a whole-run deadline; preserve the actual transport, run and operation bounds.

The communication contract supports explicit validated content and passive result selection. An included URI is not automatically followed or dereferenced by the framework's content adapter; the harness may have other actual tools and network rights. Do not give a tool permission merely because an incoming message names it. See [Privacy](../PRIVACY.md) for environment and provider disclosure boundaries.

No support claim covers every ACP method, v2, arbitrary remote transport, automatic authentication, retained sessions after recovery, built-in MCP administration or provider quotas. An agent reply is input data, not control authority. A live service can impose its own terms, charges and resource limits.

## Operational evidence

The framework records the distinctions between dispatch, result, effect and resource custody. A successful return alone does not establish that every external effect completed or that a worker was released. Keep the original attempt records, reconcile unresolved effects, and check custody before restarting or relying on cleanup. Do not infer exactly-once or physical containment from a local result. An entry marker can tell you a launch was intended without proving that it actually entered. If stop or custody evidence is incomplete, an unresolved release is an intentional honest outcome. Zero observed late output is not proof that no late output existed.

- In a supervised route, `Unreleased` explicitly signals unresolved release custody rather than representing cleanup as complete. Do not retry blindly.
- Native action-error and runtime-failure records carry the caught exception's type rather than the original message and traceback. This avoids one source of accidental disclosure, but other logs, exceptions and outcomes may still expose private data. Correlate only redacted summaries with protected local logs.

### Time and capacity limits

Choose bounds for the workload rather than equating a time limit with correctness. The runtime budget, an operation timeout, the provider's progress-stall interval and short provider control deadlines serve different purposes. See [budget configuration](manual.md#control-dispatch-and-cost). A synchronous Python callback can block inline; cooperation or actual supervised enforcement matters. A timeout is a recorded outcome, not a certificate of effect absence or physical release.

## Time and decision limits

RatchetWrap distinguishes whole-run deadlines, per-operation timeouts, approval windows, agent leases and external progress guards. Choose each limit for the boundary it governs. This is the canonical table referenced by the other guides.

### Time limits

| Boundary | Stock or default behavior | Reviewed configuration and meaning |
|---|---|---|
| Overall run | `Budget()`: 1,800 seconds. `Runtime()` without budget or policy: no deadline. `Runtime(policy=...)` without budget: 1,800 seconds. | `Budget(deadline_seconds=None)` explicitly selects no total deadline where supported. `Budget(turns=50)` does **not** omit the deadline. Closed SDK `Demand.budget(deadline=...)` defaults to no deadline. Unscoped keyed retained sessions need a finite whole-run deadline; reviewed scoped transport may instead carry a finite lease. |
| Native Function | 60 seconds stock. | Explicit positive `timeout` or applicable scope preference/cap. Async cancellation depends on cooperation; an inline synchronous function can outlive the limit before the runtime can refuse its late return. |
| Native Agent operation | 120 seconds stock. | Explicit positive `timeout`, effective scope, remaining run deadline, and applicable transport/lease bounds. |
| Procedural Gate | 300 seconds stock. | Positive explicit `Gate(timeout=...)`; only the scoped procedural `Preferences(gate_seconds=None)` form can request a timeless gate, subject to caps and run deadline. |
| Policy approval | 300 seconds stock. | Finite operation consent; minimum of applicable policy, matching rule, node and scoped settings, plus run deadline. In managed family execution, remaining consent also caps the admitted worker timeout; separate from a procedural Gate. |
| Nested subworkflow, region and parallel group | 1,800 seconds stock. | Enclosing managed operation timeout; child grants and shorter enclosing limits still apply. |
| Scoped amendment / adoption window | 300 seconds stock. | Reviewed `amendment_seconds` and `adoption_seconds` control decision windows; this is not the whole-run deadline or authorization to amend. |
| Count/named budgets | 100 native turns and 100 dispatches by default, with no named grants. | Implicit `Runtime(max_steps=...)` sets both counts; explicit Budget controls them separately. Named charges are separately accounted for. This is not a time limit. |
| Elementary `Operation.seconds` | 30 seconds. | Own finite operation bound, separate from enclosing native action and run bounds. |
| `Direct.stall` | 300 seconds without recognized distinct progress. | Explicit positive stall interval and truthful marker/sample protocol. No guarantee of arbitrary stdout resetting the timer. |
| Mounted progress | 300-second default stall interval. | Recognized progress milestones or result throughput can renew progress during eligible delivery. Not a general runtime limit or proof of release. |
| ACP scoped transport | 120-second startup, 1,800-second lease and bounded cleanup stages. | Review [transport settings](#transport-and-session-bounds) and earlier run/operation limits. |
| Internal control / cleanup | Small Podman engine controls 15 seconds, Mounted metadata controls 30 seconds; Direct watcher collection allows a 16-second cancellation cleanup interval; Mounted watcher collection allows 240 seconds. | These are bounded control paths, not overall productive-work caps. Failure to establish cleanup is unresolved custody, not proof that cleanup occurred. |

Optional scope preferences resolve stock, deployment, workflow, binding, explicit action declaration, node preference and delegated run values, with applicable caps. Runtime may then shorten the effective window by the remaining deadline. Passing larger values to only one layer cannot override other reviewed limits. Interpret a pending request's **actual** expiry, not just the value submitted when building the workflow. Time spent waiting or parked counts against applicable enclosing deadlines; parking does not renew them. An approval request can still display an expiry later than the whole run can reach. Removing the whole-run deadline removes only that deadline: action timeouts, finite retained-session leases, decision windows and provider progress guards continue to apply according to their own configuration. Product timers are distinct from a separate application supervisor's or host's watchdog. A host interruption may produce an unresolved custody or effect question even though the product never reported its own timeout.

For an operation approved in a managed family (nested workflow, parallel group, region or explicit `Composition`), the time remaining to approval expiry also caps its worker timeout, including agent startup. A valid but nearly expired approval can therefore leave the parent in `reconciling` with `pending_subtree` and no result, even when the configured action timeout is longer. Size `Policy(approval_timeout=...)` and applicable shorter limits to cover human response plus expected execution; inspect the actual request expiry. A missing result does not prove that no effect occurred. See [A run waits or refuses continuation](troubleshooting.md#a-run-waits-or-refuses-continuation).

For diagnosing a long run, establish whether the limit was a deadline, a step timeout, lease/idle expiry, a progress-stall limit or an external interruption before changing configuration. Do not measure useful work by wall-clock ceilings intended for a different boundary, and do not weaken count conservation, effect assessment, or lease handling to make a timing report look successful.

## Local compatibility boundary

### Durable storage

The reference uses glibc on Linux x86_64. Check your interpreter’s linked SQLite and local storage capabilities before choosing this route. The admission check requires Linux/compatible CPython, SQLite version at least 3.51.3 and nonzero `sqlite3.threadsafety`; the reference reports 3. A thread-safety value of 3 is the reviewed reference, not an additional exact-equality gate in the implementation. The Python interpreter used for the deployment, not a separately installed SQLite command-line tool, determines the relevant SQLite version and thread-safety setting. First publication of a new durable store needs atomic same-filesystem no-replace from a private staging directory and directory synchronization. Batch control files publish within the same directory. A foreign blank file cannot be adopted.

The database's containing directory and its lock directory must be canonical protected directories owned by the effective user, each with mode **exactly `0700`**. Protected regular files are required to have mode `0600` and one hard link. An ordinary project directory with mode `0755` is not a compatible store location; choose a dedicated private directory when preparing a new store. Do not repair an unfamiliar existing store by changing its ownership, permission bits or links in place: establish custody and the intended original identity first. Preserve the store, WAL sidecars, locks and original inode together. Other distributions and kernels require their own checks. The separate SDK-managed batch namespace lock requires effective-user ownership and no group or other write permission; `0700` is preferred there. Do not confuse that batch-root check with the stricter SQLite database-parent and lock-directory requirements.

The version floor is part of the durable support contract, not an optional performance preference. A compatible platform still needs atomic no-replace publication, locking, WAL and appropriate filesystem semantics. Do not weaken admission to make a stock distribution's older SQLite appear supported. Use trusted in-memory work if persistence is unnecessary, or obtain a compatible reviewed deployment. Store creation, inspection, ordinary park/resume and effect reconciliation have distinct ownership requirements; this profile is not a universal power-loss or migration guarantee.

### Session and environment custody

Keep retained agent sessions on compatible native routes with explicit retirement and cleanup. Managed does not take over those sessions. Communication and refusal do not establish containment or provider release. You own provider configuration, isolation and custody. Keep credentials out of arguments and records. Treat typing as partial.

### Compatible continuation

**Revise `deployment_revision` when trusted behavior changes.** A durable run's identity checks declarations and its explicit approved deployment revision; a callable's module and qualified name do not independently hash its Python implementation. A changed callback body with the old name and old revision can evade that semantic distinction. Preserve the original implementation and reviewed deployment while continuing an existing run. Use a new reviewed deployment revision for changed behavior, not an optimistic resume under the old revision.

A direct managed start publishes its reservation before input commitment and runtime input validation. A failed start can therefore consume the chosen batch name and leave protected records. Inspect the original evidence; only when no run began and effects are unambiguously absent, correct the input and use a fresh name. Never remove the reservation merely to make a second launch appear fresh.

A stored composed schedule can lack complete service identity. Do not infer missing settings from a digest; recovery requires the matching verified deployment and explicit compatibility checks. Start a new revision separately. Unchanged plain definitions and direct native manifests retain their own compatibility checks.

### Reference environment and private data

The reference environment uses CPython 3.12.16 linked to SQLite 3.55.0 and glibc 2.41. These describe one interpreter and host combination. The host distribution name alone cannot establish compatibility. A default local peer may inherit environment data. Use a scoped transport with an explicit reviewed environment key list and revision when selecting variables. Keep secrets outside logs, arguments, transcripts and examples.

LocalPeer and Evaluator may turn configuration or environment values into command arguments. These can appear in process listings and durable declarations. Start peers with a minimal parent environment, trusted executable and private workspace. Tool support belongs to the agent. A mounted profile protects only its configured operation. Treat worker diagnostics and failed preflight records as private. Correlate redacted errors with the original attempt and local logs.

### Scaling work

Balancing a family can revisit earlier roster notes for each member and check related links. When both quantities grow linearly, one balance can require quadratic work. Repeating it can cost more over a full run. Measure your workload before sizing the deployment. Pay attention to absolute time, family size, activation count and actual external service latency rather than universal percentage targets. Durable storage can add bookkeeping and synchronization around each committed boundary; that cost may be justified by the need to recover the original identity, admission and result. Compare equivalent workloads and profiles and report measured data rather than assuming uniform performance or reducing transaction safety. Prefer a smaller local design when you do not need those features.

Local direct and mounted supervision stage a complete checked request on private seekable storage before starting the watcher. Allow space for the request and existing output limits. The staged request bound is not an operating-system argument size guarantee; do not pass large payloads as command-line arguments. A cancellation signal alone establishes neither a complete transfer nor release of descendants. Keep custody failures for investigation. The supported local profile does not establish power-loss tolerance, cross-platform portability or universal isolation.

## Outside this profile

Other Python implementations or CPU architectures, Windows, WSL, macOS, BSD, distributed or multi-host execution, GPU enforcement, unrestricted live in-place chart mutation, automatic schema migration and exactly-once external effects remain outside the documented scope. The supported local profile does not establish power-loss tolerance, cross-platform portability or universal isolation.

Useful directions for future work include expanding the supported environment matrix, strengthening physical custody evidence, improving ergonomics and measuring family coordination at scale. These are possible directions, not a release commitment. Feedback and suggestions are welcome; a small, sanitized account of the workload and expected and observed behavior is especially helpful. Do not include confidential data or vulnerability details in a general feedback report. Verify the route in [Security](../SECURITY.md) before reporting a vulnerability.

[Security](../SECURITY.md) · [Privacy](../PRIVACY.md) · [License](../LICENSE) · [Notice](../NOTICE) · [Third-party terms](../THIRD_PARTY.md)
