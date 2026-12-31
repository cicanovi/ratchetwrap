"""Cold transport checks. Reads only inert JSON and prior checkpoint facts."""
import math

from ._codec import ordered_bytes


def _duration(seconds):
    return type(seconds) in (int, float) and seconds > 0 and math.isfinite(seconds)


def check_bindings(bindings):
    cleanup = ("spawn_join_seconds", "cancel_seconds", "close_seconds", "terminate_seconds", "kill_seconds")
    seconds = {"startup_seconds", "lease_seconds", "poll_seconds", *cleanup}
    sizes = {"diagnostic_bytes", "response_chars", "response_bytes"}
    switches = {"require_nonblank", "retain_across_waits"}
    keys = seconds | sizes | switches | {"idle_seconds", "environment_keys", "environment_revision"}
    for declaration in bindings.values():
        if set(declaration)-{"communication"} != {"id", "command", "cwd", "trusted_local", "session_scope", "transport"}:
            raise ValueError("invalid scoped binding")
        limits = declaration["transport"]
        if (type(declaration["trusted_local"]) is not bool or set(limits) != keys
                or any(not _duration(limits[k]) for k in seconds)
                or not math.isfinite(sum(float(limits[k]) for k in cleanup))
                or any(type(limits[k]) is not int or limits[k] < 0 for k in sizes)
                or any(type(limits[k]) is not bool for k in switches)
                or (limits["idle_seconds"] is not None and
                    (not _duration(limits["idle_seconds"]) or limits["idle_seconds"] > limits["lease_seconds"]))):
            raise ValueError("invalid transport declaration")
        names, revision = limits["environment_keys"], limits["environment_revision"]
        if (type(names) is not list or type(revision) is not str or not revision.strip()
                or any(type(k) is not str or not k or "=" in k or "\x00" in k for k in names)
                or (names and revision == "empty") or len(names) != len(set(names))):
            raise ValueError("invalid transport authority")


def check_version(old, current, bindings, revision):
    fields = {"identity", "child", "direct_child_exited", "connection_closed"}
    if not fields <= set(current) <= fields | {"session_id", "cleanup_observed", "not_acquired"}:
        raise ValueError("invalid resource facts")
    if old is not None:
        if (ordered_bytes(current["identity"]) != ordered_bytes(old["identity"])
                or old.get("cleanup_observed")
                or (old["child"] is not None and ordered_bytes(current["child"]) != ordered_bytes(old["child"]))
                or ("session_id" in old and current.get("session_id") != old["session_id"])):
            raise ValueError("mutated resource identity")
        return
    who = current["identity"]
    binding = bindings[who["binding"]]
    timer = who["lease"]
    if (set(current) != fields or current["child"] is not None
            or current["direct_child_exited"] or current["connection_closed"]
            or binding["trusted_local"] is not True or
            set(timer) != {"origin", "domain", "seconds", "revision", "expires"}
            or not _duration(timer["seconds"])
            or ordered_bytes(timer["seconds"]) != ordered_bytes(binding["transport"]["lease_seconds"])
            or type(timer["revision"]) is not int or timer["revision"] != revision
            or type(timer["origin"]) not in (int, float) or not 0 <= timer["origin"] < timer["expires"]
            or not _duration(timer["expires"]) or timer["expires"] != timer["origin"] + timer["seconds"]):
        raise ValueError("invalid lease at acquisition")


def check_root(facts, root, born, event):
    who = facts["identity"]
    if born:
        capture = root["capture"]
        session = capture["session"]
        if (not root["entered"] or who["operation_id"] != root["activation_id"]
                or session["incarnation_id"] != who["incarnation_id"] or session["binding"] != who["binding"]
                or session["key"] != who["session_key"] or session["intent"] not in ("create", "fresh")
                or who["lease"]["domain"] != root["clock"]["domain"]
                or who["lease"]["origin"] > root["clock"]["lower"]):
            raise ValueError("lease outside captured dispatch")
    if event is None:
        if (facts["direct_child_exited"] or facts["connection_closed"]
                or "cleanup_observed" in facts or "not_acquired" in facts):
            raise ValueError("release without observation")
        return
    data = event["data"]
    expected = who["operation_id"] if who["session_key"] is None else None
    if (facts.get("cleanup_observed") is not True or event["operation_id"] != expected
            or any(data[key] != who[key] for key in ("incarnation_id", "binding", "session_key"))
            or any(data[key] is not facts[key] for key in ("direct_child_exited", "connection_closed"))
            or data.get("not_acquired") is not facts.get("not_acquired")
            or ("not_acquired" in facts and (facts["not_acquired"] is not True
                or facts["child"] is not None or "session_id" in facts
                or not facts["connection_closed"] or not facts["direct_child_exited"]))):
        raise ValueError("inconsistent direct release observation")
