# Known limitations

[Home](README.md) · [Support and execution limits](docs/support.md) · [Roadmap](ROADMAP.md)

RatchetWrap 0.1 Alpha is an early-stage workflow and factory-building framework. The goal is to make its supported behavior useful and clear, not to claim that every possible workload has been established. The distinction between an implemented interface, an observed behavior and a complete deployment guarantee matters.

This page is a concise overview. The [detailed support guide](docs/support.md) is the authoritative technical reference for host prerequisites, provider-specific controls and operational boundaries.

| Area | Current boundary |
|---|---|
| Environment | The reference environment is Linux x86_64 and CPython 3.12. Broader Python/dependency ranges in package metadata do not establish compatibility with every release, architecture, platform or interpreter. |
| Local execution | Ordinary trusted callbacks run with the privileges of their Python process. Typed values, declared logic and policy are not a sandbox for arbitrary code. |
| Authoring interfaces | The simplest LocalReview profile accepts a deliberately limited grammar of typed named functions. Use explicit Step/native authoring for other supported shapes. Static typing coverage is partial; interfaces can evolve during Alpha. |
| Governance | Policy, approval and budget rules constrain declared execution; they do not prove the trustworthiness of application code, an external provider, a declaration, or AI-generated content. Nonmatching approval or prohibition selectors are silently ignored, and placement or nesting can change names. Use stable declared `effect:` selectors for approvals or prohibitions that must follow reusable work, and [verify their application](docs/manual.md#control-dispatch-and-cost). |
| Durable work | Compatible Python-linked SQLite ≥ 3.51.3 with nonzero thread safety (the reference reports 3), the original reviewed deployment and a protected local filesystem are required. The SQLite store’s immediate containing directory must be owned by the effective user and have mode exactly `0700`; protected store files require `0600`. See [local compatibility](docs/support.md#local-compatibility-boundary). Retain the original store, lock and sidecar state and the compatible clock domain. No portable continuation, automatic store migration, multi-host writer, distributed operation or power-loss guarantee. |
| Estimates and scale | Closed estimates apply to the declared conditions; open-ended planning and feedback may require an explicit finite budget. Estimates do not promise completion, service availability or identical performance across workloads. Family accounting can grow more expensive as the family grows. |
| Agent communication | Optional ACP support covers a bounded local stdio v1 subset. Peer capability, external service, tool behavior, fees, access, privacy and cleanup are separate concerns. |
| Physical execution | Advanced worker routes have different prerequisites and control envelopes. Actual final stop, complete process or group custody, material boundaries and cleanup of advanced providers are not established across all interruption scenarios. Treat Direct, Podman and Mounted physical execution as experimental for trusted workloads only; do not rely on it as a universal isolation guarantee. |
| External effects | Process exit, returned output, material completion and verified release are different facts. An unresolved operation may have affected the outside world. RatchetWrap does not promise exactly-once external effects or safe automatic replay. |
| Time and interruption | Product run limits, action timeouts, approval windows, leases and provider stall limits are separate; waiting may consume a deadline and trusted synchronous code may not be preemptible. For managed family execution (such as applicable nested or scheduled routes), the remaining operational approval window also bounds worker timeout, including startup. A nested failure with unsettled effects can hold its parent even when the child is terminal. See [recovery guidance](docs/troubleshooting.md#a-run-waits-or-refuses-continuation). The removal of a run deadline does not remove other bounds; a trusted synchronous callback may already have caused an effect by the time a late return is refused. See [time and decision limits](docs/support.md#time-and-decision-limits). |
| Deployment changes | The original deployment revision is part of durable compatibility. Changing the implementation while reusing a declared revision is not a supported migration or proof of identity; manage the revision explicitly when semantics change. |
| Release and compatibility | Use matching distributions and a clean environment. No stable Alpha API, in-place upgrade or general backward compatibility promise. |

## Which profile should I rely on?

**Trusted ordinary local work** is the starting point. Run your own reviewed Python code, inspect the outcome, and use the supported native or SDK composition interfaces without unnecessary external infrastructure.

**Durable local work** is a supported direction under the reference's more demanding prerequisites. Check the SQLite library linked into the actual interpreter and the compatible protected store and deployment settings before starting. Preserve the original run and deployment if work is interrupted.

**Agent communication** is optional. The supported protocol scope is bounded local stdio ACP v1, not a guarantee about every endpoint, model, remote service, harness or account. The application decides what to disclose, how to validate the proposed result and what the workflow may execute.

**Advanced physical worker execution** requires separate evaluation of the selected host, commands, materials and provider. The existence of a configurable control or an observed successful return does not establish complete physical containment or resource release. Review the actual progress-marker/sample configuration before using supervision for quiet long-running jobs; arbitrary stdout is not a general progress guarantee. Do not use the experimental routes as security boundaries for arbitrary or untrusted workloads.

The exact operational requirements and options are collected in [Support](docs/support.md); the [Operator manual](docs/manual.md) explains why an outcome, claimed external effect and independently established custody are distinct.

## Practical guidance

- Start with the simplest local workflow appropriate to the work. Configure persistence, agents and workers only when they add something you need.
- Know what code and dependencies you trust, what data is available to each participant, and what the deployment actually authorizes.
- Before depending on durability or physical controls, verify the prerequisites and limitations for your chosen environment and route.
- If an operation's effect or custody is uncertain, preserve the relevant records. Do not assume that an unsuccessful result means it did nothing, or that a successful result means it released all resources.
- Use synthetic, minimal inputs when reporting issues. Keep secrets, raw durable stores, private workspaces and provider records private.

Alpha users can help us learn where these boundaries should evolve. If you've found a concrete situation in which a limitation prevents useful work, we want to understand it. See [Contributing](CONTRIBUTING.md); report suspected security problems privately as described in [Security](SECURITY.md).
