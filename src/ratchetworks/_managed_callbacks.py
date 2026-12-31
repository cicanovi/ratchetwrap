"""Exact family callback attempts. Captures never contain executable objects."""

from .contracts import digest
from ._durable import DurableRunError


class CallbackHold(Exception):
    """Internal cooperative stop of this branch alone."""


def held_callbacks(log):
    active = {}
    withdrawn = set()
    for note in log.notes:
        kind = note["kind"]
        data = note["data"]
        if kind in ("withdraw", "unmet", "refusal"):
            withdrawn.add((note["run_id"], data["request"]))
        if kind == "callback_pending":
            active[data["subject"]] = note
        elif kind in ("callback_release", "callback_done"):
            active.pop(data["subject"], None)
    for subject, note in active.items():
        data = note["data"]
        if (
            data["recovery"] == "hold"
            and note["epoch"] < log.epoch
            and (note["run_id"], data["request"]) not in withdrawn
            and not log.stopped(note["run_id"])
        ):
            yield dict(
                subject=subject,
                run_id=note["run_id"],
                reason="callback_recovery",
                invocation=data["invocation"],
                phase=data["phase"],
                rank=data["rank"],
                generation=data["generation"],
            )


def invoke_callback(run, phase, rank, input_id, execute, restore, request=None):
    """Execute and capture once, or consume a new, exact permission to repeat.

    The pending write occurs before user code. An interruption before the done
    write (even after returning from user code) is an ambiguous attempt.
    """
    family = run._family
    log = family.log
    rid = run.run_id
    adaptive = phase in ("trigger", "adaptation_builder")
    anchor = run._parent if adaptive else run
    site = run._descriptor["site"] if adaptive else run._node
    spec = anchor._definition.metadata[site]
    inv = anchor._activation_id
    identity = dict(
        invocation=inv,
        site=site,
        phase=phase,
        rank=rank,
        request=request,
        input_id=input_id,
        value_id=run._committed_value_id,
        recovery=spec.callback_recovery or anchor._definition.callback_recovery,
    )
    prior = family.find("callback_pending", rid, **identity)
    generation = 1
    if prior:
        subject = prior["subject"]
        result = family.find("callback_done", rid, subject=subject)
        if result is not None:
            if result["error"] is not None:
                raise ValueError("captured managed callback failure")
            return restore(result["output"]), result["output"]
        if prior["recovery"] != "repeat" and not family.find(
            "callback_release", rid, subject=subject
        ):
            run._barrier = "callback_recovery"
            raise CallbackHold
        generation = prior["generation"] + 1
    attempt = dict(identity, generation=generation)
    subject = digest([family.root_id, rid, attempt])
    log.note("callback_pending", rid, dict(attempt, subject=subject))
    if not family.check(run) or not family.check_window(anchor):
        run._barrier = "callback_authority_unavailable"
        raise CallbackHold
    try:
        value, output = execute()
    except DurableRunError:
        raise
    except Exception as exc:
        log.note("callback_done", rid, dict(subject=subject, error=type(exc).__name__, output=None))
        raise
    log.note("callback_done", rid, dict(subject=subject, error=None, output=output))
    return value, output
