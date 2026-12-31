# Troubleshooting

[Home](../README.md) · [Quickstart](quickstart.md) · [Operator manual](manual.md) · [Support](support.md)

Start with the symptom, not the most invasive remedy. A refused declaration, blocked dispatch, waiting decision and failed external operation require different responses.

| What are you seeing? | Start here |
|---|---|
| A message while you write or start a workflow | [Common first problems](#common-first-problems) |
| Package or import not found | [Installation and imports](#installation-and-imports) |
| Workflow will not build, bind or dispatch | [Declaration and dispatch](#a-design-or-dispatch-is-refused) |
| A step failed and the result has only an exception type | [Diagnose a failed step](#a-step-failed-and-i-need-the-full-error) |
| Run is waiting, parked or refuses to reopen | [Run state and continuation](#a-run-waits-or-refuses-continuation) |
| Deadline reached, worker stopped or peer disconnected | [Timeouts](#a-deadline-is-reached), then [worker and peer](#a-worker-or-peer-stops) |
| Unsure whether the first start committed | [Interrupted first start](#interrupted-first-start) |
| Store, lock or budget mismatch | [Local storage and grants](#local-storage-and-grants) |

**When an effect or resource is unresolved:** stop using the affected resource, retain the original records and avoid automatic retries. First establish what entered, what changed and who still owns the work.

## Common first problems

Messages identify a boundary, not always a complete diagnosis. Read the actual phase and result; a failed or timed-out operation may still have changed an external system.

### While you write the workflow

| Message | What it means and what to do |
|---|---|
| `use actual concrete local types or explicit typed Step` | `LocalReview` met a type outside its short list, or an annotation that is text. Use [`Step`](tutorials.md#use-explicit-data-contracts) for other types. For the short form on Python 3.12, omit postponed annotations if its concrete types are otherwise suitable. |
| `expected named unary local function without captures or options` | The function is async, a lambda, a method or a wrapped function, or it has a default value or more than one argument. Use `Step`. |
| `require one typed input and a typed return` | Annotate the argument and the result. |
| `uniquely named stages required` | Two functions in a `LocalReview` have the same name. |
| `local pipeline port mismatch` | The result type of one function differs from the argument type of the next. |
| `unwired required exits [('review', 'rejected')]` | The step `review` can end as `rejected`, and no link says where that goes. Add one. |
| `unguarded fallback must be last` | For the same state and event, a link without a condition comes before another conditional link. Move it to the end. |
| `unreachable action states: …` | Nothing leads to that step. Add a link, or remove the step. |
| `active event loop, use await finish() or async with start()` | You called `factory.run()` inside a running event loop. Use `await factory.finish(value)`. |
| `durable callback needs explicit pin and detached config` | A durable callback requires a compatible stable declaration. The transient wrapper described below is refused; use an appropriate explicitly pinned, configured route for callbacks outside the plain supported shape. |

### When a run ends early

Look at three fields of the result: `outcome` says how it ended, `state` names the step, and `reason` says why.

| `reason` | What it means and what to do |
|---|---|
| `no_permitted_transition` | No eligible transition covered the operation’s result or event. Inspect `detail`, the actual state/event and guard order. Author the intended adverse route if missing, such as `on="failed"` or `on="expired"`; do not add a success edge to hide a failure. |
| `preparation_error` | The operation could not prepare its input or other required configuration. An input-schema mismatch is one possibility. Check the original recorded phase before assuming admission or performing any external operation. |
| `invalid_result` | The executor reported an invalid result or the returned value could not be validated or copied. Check the declared output contract and the effect record. |
| `chart_error` | The chart reported an error. A guard that raises or returns a non-Boolean is one cause. Check transition and guard behavior. |
| `named_budget_exhausted` | A required named grant was absent or exhausted and no eligible exhaustion route handled it. Check the grant, links and guards. |
| `dispatch_budget_exhausted` | No dispatch allocation remains. Review the design and the original allocation; do not overwrite a bound run’s grant. |
| `turn_budget_exhausted` | The run used all its turns, 100 by default. Make sure a loop has an actual exit and correct bounds before proposing any larger allocation for a separate new run. |
| `deadline_exceeded` | The whole run ran out of time. See [A deadline is reached](#a-deadline-is-reached). |
| `action_error` on a nested step | A nested step reported an error. Inspect the owning run's `family_events` and the recorded child outcome/effects; reconcile unresolved state before retrying. |
| `policy_denied` | The policy does not permit that step, or prohibits it. See [dispatch and cost](manual.md#control-dispatch-and-cost). |
| `interactive_approval_required` | `Runtime.run` reached a decision without an approver and ended blocked. Inspect any earlier effects before starting fresh. For interactive work, use an owned run from the outset and [answer its current request](tutorials.md#handle-a-real-decision). |

### When you wait, store or return

| Message | What it means and what to do |
|---|---|
| `approval mismatch or expired` | The answer came too late, or belongs to an earlier question. Look at the current `run.requests`. |
| `scheduled workflows require managed start/advance_batch` | A workflow with a `Schedule` is driven in visits. See [Dependency scheduling](tutorials.md#dependency-scheduling). |
| `durable local storage requires linked SQLite 3.51.3 or newer…` | The SQLite inside your Python is too old, or lacks thread safety. [Check it](quickstart.md#check-sqlite-for-durable-runs). |
| `unsafe storage object type, owner, permissions or link count` | The immediate folder holding the SQLite store must belong to the running user, with permission mode exactly `0700`. Protected files require `0600` and the expected owner, kind and link count. For new work use a fresh private folder, for example `mkdir -m 0700 my-runs`. For an existing store, find out what changed without editing its contents, path or permissions as a workaround. |
| `storage path must be canonical, not an alias` | The path must be canonical; a symbolic-link alias is one cause. Use the actual original canonical location, never rename or move an existing store just to satisfy the check. |
| `store does not exist` | With `create=False`, the path must point to the original file. |
| `local writer already owns lock` | An existing owner or stale/uncertain resource record prevents acquisition. Let a known owner finish or park; inspect an uncertain owner rather than deleting locks. |
| `durable execution requires an explicit trusted deployment_revision` | Give the `Runtime` a `deployment_revision`, such as `"article-1"`. |
| `incompatible durable definition` | The workflow or recorded compatibility identity differs. Compare workflow, explicit deployment revision, budget, policy, Python and package versions with the original. Return with the original. |

If a step returns late but visible work exists, establish effect and custody before another attempt. A prepared batch folder can exist even if no run root was bound; see [Interrupted first start](#interrupted-first-start).

## Installation and imports

Use the exact interpreter from the environment that should be running RatchetWrap. From the matching source directory or your working directory, check the active interpreter and installed owners without importing the application. Replace the example interpreter path if yours differs.

```sh
PY=.venv/bin/python
"$PY" -I -B - <<'PY'
import importlib.metadata as md
import importlib.util as util
import platform, sqlite3, sys
print(sys.executable, platform.machine(), sys.version_info[:3])
print("SQLite", sqlite3.sqlite_version, sqlite3.threadsafety)
owners = md.packages_distributions()
for root in ("ratchetworks", "ratchetworks_sdk", "ratchetworks_frames", "ratchetworks_guest", "acp"):
    spec = util.find_spec(root)
    print(root, owners.get(root, []), spec.origin if spec else "absent")
PY
"$PY" -I -m pip --isolated --disable-pip-version-check check
```

Treat paths as private. In the native-only profile you should not accidentally import an SDK module from a checkout or unrelated installed distribution. Do this check from a clean environment with the intended installed artifacts, rather than adding a source tree to `PYTHONPATH` to mask the error. The printed executable and module origins should be the actual intended environment. Dependency consistency does not authenticate an artifact; compare the original source or artifact manifest separately.

`ratchetworks` belongs to `ratchetwrap`. The three SDK roots belong to `ratchetwrap-sdk` and should be absent from native-only installs. `acp` belongs only in ACP profiles. A namespace summary is a clue. Inspect each distribution's file list and RECORD if ownership is ambiguous.

| Symptom | Next action |
|---|---|
| `import ratchetwrap` fails | Use `import ratchetworks`. The distribution and import names differ. |
| Wrong origin, legacy package or multiple owners | Leave the existing environment intact. Start a new environment with the matching reviewed framework source or verified artifacts. Uninstalling one overlapping package can remove another's files. |
| Missing binary wheel or hash mismatch | Check CPython ABI, Linux architecture, exact profile and trusted wheel source. Stop on a mismatched hash. Do not disable checks or install a similarly named package. |
| SDK name missing after a wildcard import | Import `LocalReview`, `Scope`, `Managed` and other explicit names directly from `ratchetworks_sdk`. |
| Active event loop error | Use `await factory.finish(value)` for a simple local binding. Take ownership with `async with factory.start(value)` for managed work. |

## A step failed and I need the full error

Runtime records often retain the type of a callback exception rather than the complete exception text. A diagnostic containing only `ValueError` does not tell you what Python value triggered it. Use the result's state, reason and settlement to localize the failure.

For a pure function, reproduce the problem with synthetic data directly and compare expected and actual values at the relevant input/output boundary. **Do not call a real effectful callback with an earlier production input just to learn its failure message.** That bypasses admission, grants, custody and reconciliation.

During development of a trusted *in-memory* explicit SDK step, a wrapper can log a local traceback. This complete example uses only a synthetic parse error and an explicit non-durable declaration; it is not a durable callback identity pattern.

```python
import asyncio, functools, logging
from ratchetworks import Runtime
from ratchetworks_sdk import Blueprint, Pipeline, Step

def logged(fn):
    @functools.wraps(fn)
    def call(value):
        try:
            return fn(value)
        except Exception:
            logging.exception("%s failed", fn.__name__)
            raise
    return call

def parse(text: str) -> int:
    return int(text)

flow = Blueprint("parse", Pipeline(Step("parse", logged(parse), str, int))).build().native()
result = asyncio.run(Runtime().run(flow, "seven"))
print(result.outcome.value, result.state, result.detail)
```

The expected final stdout line is `failed parse ValueError`; a traceback is also emitted to logging. The wrapper preserves the raised error for runtime handling but does not fit the short LocalReview grammar or the unmodified durable callback declaration. An async wrapper would have to await the actual async function. Keep such diagnostics private even for debugging; exceptions can contain values, filenames, configuration and provider replies. A type-only result is not a privacy guarantee for every log or artifact.

## A design or dispatch is refused

**Port mismatch.** Check concrete annotations, order, names, defaults and captures. Local functions must be synchronous and unary. Postponed annotations are strings on the reference interpreter. For richer signatures use explicit `Step` declarations and review the deployment.

**Unwired exit.** Inspect `fragment.exits` and the actual source/event pair. Connect adverse exits separately. Give each placement a distinct name. Put the default edge last.

**Changed grant or product.** Compare the new declaration and runtime with the approved identity, policy, revisions and budget. Obtain a fresh independent review for a changed deployment. Never calculate an expected identity from the untrusted replacement or silently increase a limit.

**Data rejected by a schema.** Check the value and declared input/output types at the failing boundary, not just their printed form. Pydantic may coerce inputs under its normal rules. Use explicit strict schemas where coercion would be unsafe.

**No dispatch.** Check active prohibitions, permit coverage, capability requirements, remaining turns, dispatches and named charges. `requirement_unmet` indicates an unmet declared requirement; declaring a requirement does not supply the capability. Structural readiness in a schedule does not guarantee admission. Preserve the refusal reason and any existing charge records.

**Same result type, different input identity.** A valid schema can normalize values, but a specific managed durable start can also commit to the exact ordered input representation and concrete types. Equality after a transformation may not prove that the input is the one originally committed. Preserve original order and type distinctions and use the operator's exact admission/recovery contract rather than changing a record to match a new input.

**Function or state name issues.** Use uniquely named steps, valid declared state IDs and explicit graph edges. Report a collision with an internal name as a small synthetic reproduction with its exact package versions. Do not rename fields in an existing store or patch upstream state-machine code to make a continuation open.

## A run waits or refuses continuation

Inspect the owning run or cold status before deciding what to do. A reconciliation hold is not an ordinary approval, and terminal status does not settle every external effect.

| `run.status.state` | First action |
|---|---|
| `ready` | An incomplete visit can be ready without having failed. Continue only through the authorized driver; scheduled work uses the appropriate batch visit. |
| `waiting` | Inspect the current requests. A family can have more than one. |
| `reconciling` | Examine the holds and available recovery choices; do not guess. |
| `closing` | Let the current driver complete cleanup; do not start a rival driver. |
| `ended` | Read the result and any unresolved effect or release evidence. |

**Pending approval.** Check `run.requests` on the owner of the family. Compare the current subject and operation with what the participant reviewed. A stale, rejected, expired or already consumed request grants no permission. Discard stale input. Use only the current authorized path. A submitted decision alone does not drive a native run. The managed `submit` visit records and parks; managed `decide` also drives.

**Store cannot open.** A local in-memory workflow does not need a durable store. If you chose durability, check the Python-linked SQLite version and thread safety, private parent directory, canonical path, filesystem and machine identity. The executable named `sqlite3` on the shell path can be different. The store directory must have mode exactly `0700`, not just ordinary project-directory permissions. A busy writer must finish or release ownership through the deployment's normal process.

**Incompatible durable definition.** Compare exact interpreter patch, deployment revision, graph, policy, budget, bindings and dependency versions. Even installing the optional ACP client changes recorded compatibility. Use the original matching environment and the original store in place. No supported repair involves rewriting a revision, copying a database, removing locks or changing its identity.

**Held with `pending_subtree`.** Inspect the owning root’s `requests`, `managed_holds`, `hierarchy()` and, for an active linked child, `child_status(run_id)`. A child may need a decision, exact reconciliation evidence or verified cleanup; a missing result does not mean nothing ran. Use `reconcile_child` or `child_recovery` only where eligible. In the default end-on-unsettled-effects profile, a terminal child with unresolved effects can leave the parent held: another `advance()`, park/reopen or a reconciliation submission cannot rewrite terminal history. If appropriate, cancel through the owning root and drive cancellation with `await run.advance()`; neither cancellation nor a timeout proves effect absence or released resources. For new reviewed durable work, `unresolved_effects="hold"` can keep an unresolved operation available for reconciliation; declare failure-safe effects only where truthful. Do not retry automatically.

**Clock, effect or resource hold.** Preserve the original request and observations. Inspect `run.status.holds` and the allowed recovery choices. If time authority is uncertain, do not reinterpret a local clock reading as permission. Seek independent evidence of the specific operation. A positive audit or a previous successful job does not settle it.

### A parked run exists, but I cannot safely reopen it

Start with a cold inspection using the original interpreter and store. Compare the returned root, checkpoint/revision and deployment declaration with your own recorded start. Verify that no other driver owns the run. A useful read is not permission to alter the store. Then compare the exact runtime and its dependencies, the workflow's typed graph/metadata, policy, budget and trusted deployment revision. Treat package upgrades (including adding the optional ACP dependency) as environment changes, not harmless repairs. If the original deployment cannot be reconstructed compatibly, preserve the run rather than transferring, editing or replaying it. New work belongs in a separately reviewed deployment.

When the root is part of a managed application, verify its original start, claim and pin records too. A different or newly created root with the same display name does not establish continuity. See [the original binding](manual.md#reopen-the-original-binding) and [interrupted first start](#interrupted-first-start).

## A deadline is reached

Determine which limit actually fired. The overall run budget, step timeout, decision window, peer lease, provider timeout and progress-stall guard can apply separately. Start with the result’s detail/reason rather than inferring the limit from elapsed time:

| Recorded symptom | Check |
|---|---|
| `action timed out` | Step timeout (`Step(..., timeout=...)`) and shorter effective bounds |
| `no permitted transition for expired` | Gate expiration and explicit `expired` route; review `ApprovalGate(..., timeout=...)` |
| `approval_expired` | Policy approval duration (`Policy(approval_timeout=...)`) and exact current subject |
| `deadline_exceeded` | Overall run deadline, including waiting and parking |

Change time settings only for an appropriately reviewed new run where continuation does not require the original identity.

| Example | Likely boundary to inspect (do not guess from elapsed duration alone) |
|---|---|
| A run with explicit Policy stops after 30 minutes, even though a human has not answered | Implicit overall run deadline or explicit default Budget. A reviewed `Budget(deadline_seconds=None)` for a new run can remove that overall deadline where supported; it does not remove approval windows or retained-session requirements. |
| Human returns to a default gate after more than 5 minutes | Procedural gate expiration; check actual request expiry and route. A policy approval is a different finite consent condition. |
| A synchronous function returns after 60 seconds and work exists but no accepted result | The usual Function operation timeout and any shorter effective cap. An inline function may return too late for adoption; no general forced termination. |
| A local external worker remains quiet for 300 seconds | The applicable progress guard. For Direct, only distinct matching markers/samples renew progress; arbitrary stdout, repeated lines or empty marker/sample configuration can lead to a stall even during useful work. |
| ACP connection times out, or a retained session becomes unusable | Operation, startup, peer lease/idle and run bounds; inspect the binding/incarnation and actual protocol lifecycle. |
| Another process, supervisor or host interrupted the run | External interruption, not automatically a framework timer. Establish actual record, phase, effects and custody before any retry. |

1. Inspect the recorded outcome, reason, budget and settlements; distinguish a timed-out operation from a blocked or failed one.
2. If you own a new deployment, choose explicit reviewed limits that reflect its expected work, including whether a run deadline is appropriate. The original bound run's deadline and authority cannot be silently replaced or enlarged on resume.
3. If a callback or worker was admitted, independently establish any material effect and resource release. Synchronous Python may block inline; neither a timeout result nor a cancellation signal guarantees that every external process or descendant stopped.
4. If the evidence is incomplete, preserve the records and use the appropriate reconciliation path rather than rerunning immediately.

See [dispatch and cost](manual.md#control-dispatch-and-cost), the [time policy matrix](support.md#time-limits) and [provider-specific controls](support.md#choose-an-execution-route).

Do not remove finite operation or provider cleanup bounds merely to make an application look successful. Set time policies for real expected work in a newly reviewed deployment. Where an operator needs a long day-scale decision or calculation, review *both* the overall runtime deadline and local time window, and preserve the original budget for continuation. A cancellation signal, test harness deadline or watchdog timeout is not by itself a claim that the admitted operation was logically incorrect, absent or safely released.

## A worker or peer stops

- A stranded `busy-` file under `operations/` can contain the attempt's JSON ticket. With authorized read access, match its claim, subject, visit, placement and key against the protected entry, return and provider records. A `held-` claim in an elementary operation also needs reconciliation. Never delete a claim to unlock a retry.
- For a Direct `progress stalled` error despite visible output, check the worker's actual marker and sample declarations, whether distinct milestones arrived, and whether buffered output flushed in time. A `started` marker used to classify a rejection is not a progress declaration. On an independently reviewed new attempt, use truthful progress instrumentation and a reasonable interval appropriate to the work. Do not fabricate milestones or remove the guard as a workaround.
- For `worker supervision unavailable` check Linux subreaper support, `/proc`, `libseccomp.so.2`, the host policy and executable. Compare actual virtual memory, file, log, disk and progress limits with [Support](support.md). Avoid switching to less restrictive execution on failure.
- An entry-intent marker, an empty observation set, or zero late/discarded outputs cannot prove that no operation entered or emitted a frame. A stop before observation can leave release unresolved; an `Unreleased` report means the required release was not confirmed, not necessarily that the process is still running. It should prompt inspection, not an assumption of cleanup.
- If an otherwise valid command is refused by the OS for argument size, inspect the serialized argument vector and inherited environment. Request-data capacity and OS argument limits differ; use the documented stdin or staged-input route rather than stuffing the request into a large argument.
- For Podman, check the local rootless engine, cgroup v2 delegation, private runtime directory, reviewed image ID and permitted mounts. Retain the role, launch identity, stop order, delivery status and cleanup evidence. A later empty process list cannot establish earlier group custody.
- For ACP, verify the exact client version, peer working directory, negotiated v1 capabilities, binding and session. The client supplies no MCP servers. A nonempty list is refused by the local peer. A tool refusal and a successful text reply can coexist. Treat missing release evidence independently. Check provider authentication, allowance and availability with the provider outside the workflow.

### Suspected effect or custody failure

A valid output, an observation of an exit, an asserted release and the durable record are distinct. Begin by identifying the original run/operation, attempt identity, actual recorded entry, expected artifact/material and applicable external participant. Check the actual committed result or captured observation before accepting new data. A fresh process list can confirm a current snapshot but cannot prove what happened earlier. A missing record, timeout, zero discarded frames or failed result cannot establish whether an external side effect happened. Do not clear an operation lock or busy/held claim to experiment.

When an effect is positively identified, a separate trustworthy observation can support the applicable recovery submission. A known effect still does not prove its corresponding result or release. A future attempt needs its own valid authorization and resource custody. If a hold remains, preserve it and isolate the affected resource while continuing independently authorized work elsewhere where safe. Use the recovery contract in [manual](manual.md#decisions-and-recovery).

When investigating a problem, use synthetic data and redact paths, prompts, credentials, work IDs and raw history. For suspected vulnerabilities, verify the reporting route described in [Security](../SECURITY.md) and use only a confirmed confidential channel.

## Interrupted first start

Preserve the entire original directory. Messages such as `batch already prepared, inspect original evidence` or `conflicting start records` require inspection of the original start. A refused input or setup can leave a prepared batch name even if no run root was recorded. Do not assume the name is reusable. A leftover stage, setup result or claim alone cannot justify replay. If the original records show that no run was bound and no effect entered, use a separate new batch name for corrected new work. Inspect the exact original store and root under the same approved deployment. A different claim in a shared store cannot authorize that root. Where the original commitment proves the binding, recover its pin without driving work. Otherwise leave the evidence intact for reconciliation. Never create an empty database over the suspected store or guess an omitted schedule setting.

For a missing root reference, distinguish the case where the original exact claim locates a compatible root from the claimless dedicated-empty-store case. The latter requires the original start commitment and unique compatible initial work. A shared store, active root, subsequent progress, changed ordered input or unknown revision is not proof of such a repair. An explicit repair that succeeds is a stopping diagnostic, not consent to run. Inspect the recovered identity and then separately decide whether continuation is authorized.

## Local storage and grants

Treat diagnostics, including absolute paths and modes, as private. Store creation can report `StoreError`, filesystem or SQLite failures. The actual database, its `.locks` directory, and any `-wal` and `-shm` sidecars belong to the original namespace. `original store lock missing` is a reason to preserve evidence and locate the original ownership record, not create a replacement lock. A missing file alongside an existing run-lock directory does not identify an unused location. Retain orphan stages, locks and sidecars. Choose a new protected location for a new run. Dispose of a whole companion namespace only for your own verified disposable, stopped fixture. Never remove an unknown lock or clean a live store.

When a resume refuses, check the original budget including zero keys, key order and deadline. A newer calculation may differ even for similar work. Preserve exact committed input representations, too: ordering and type distinctions can be material even for equal-looking values. If the old values or original authority cannot be established, leave the run untouched. Check the schedule revision separately. For malformed mapping inputs, a shape or value error warrants inspecting the supplied names and observation stability before retrying a new fixture.

### Preparing a clean isolated reproduction

- Use a fresh virtual environment with the same reviewed package versions and trusted dependency sources. Record the interpreter and linked SQLite versions. Prefer in-memory synthetic inputs for shape, routing or budget issues.
- If the observed issue requires persistence, use a new private disposable store and the same supported SQLite profile. Exercise only the affected boundary; do not run a production workflow or migrate a user's original store for diagnosis.
- If a worker or agent is involved, first determine whether a local synthetic participant can reproduce the issue. Use a controlled local participant and no private data; a synthetic exchange does not pronounce on an external service or physical isolation.
- Keep the expected vs actual observation, exact failing boundary and minimal context. If the result is unresolved, say so. Retain the original private evidence separately.
- Do not edit a reviewed run or enlarge a grant to produce a passing reproduction. A changed experimental setup needs a separate identity.

## Asking for help

A useful report describes the smallest relevant workflow, the exact installed package and interpreter versions, the profile selected, the expected behavior, and the actual status and reason. Include only a sanitized excerpt of the diagnostic. For durable or external work, say whether the run, operation, effect and release are known or unresolved.

Keep original records privately for local diagnosis. Share only copies with credentials, paths, prompts, identifiers, proprietary material and provider data removed. A general support discussion is not a confidential vulnerability-reporting route.

[Supported scope and limitations](support.md) · [Operator manual](manual.md)
