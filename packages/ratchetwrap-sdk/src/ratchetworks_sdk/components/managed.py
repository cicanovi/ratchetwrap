"""One native owner action per call and explicit, release-scoped specialization.

On-disk control data belongs to a trusted local deployment. Permissions and
issuer trust come from the operator, never from a workflow, user order or
download. This is not a Python sandbox or an authority for any native vote.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
import asyncio
from dataclasses import dataclass, asdict, field
from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
from types import MappingProxyType
import re
import tempfile

import ratchetworks as rw

from .lifecycle import Factory, submit_decision
from ..infra.checks import acquire, decode, Source, State
from ..kernel import Blueprint

_SOURCE = Source("local", "1", "read", "deployment")


def _canonical(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",",":")).encode()


def _sha(data):
    return sha256(data).hexdigest()


def save(path, data):
    """Durable replacement of one ordinary private projection file."""
    path=Path(path)
    if path.resolve()!=path.absolute():
        raise ValueError("indirect destination")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data if type(data) is bytes else _canonical(data))
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)
    parent = os.open(path.parent,os.O_DIRECTORY|os.O_RDONLY)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)


def read(path):
    """Decode a trusted local application file. Untrusted data needs a fixed bound."""
    raw=Path(path).read_bytes()
    return decode(raw, limit=max(1,len(raw)))


def _observed(path, limit=1<<20):
    row,=acquire(path.absolute().parent,_SOURCE,(path.name,),limit=limit)
    if row.state is not State.VERIFIED:
        raise ValueError(f"control file {path.name}: {row.state}")
    return row.data


# Batch records project native facts. They grant neither start nor resume authority.
from contextlib import contextmanager, ExitStack
import ctypes
import errno
import stat
import threading

_NAMES = ("root.reserve", "root.start", "root.claim", "root.json")
_LOCKS = set()
_GUARD = threading.RLock()


def _child():
    _GUARD.release()
    while _LOCKS:
        os.close(_LOCKS.pop())


if hasattr(os, "register_at_fork"):
    os.register_at_fork(before=_GUARD.acquire, after_in_parent=_GUARD.release,
                        after_in_child=_child)


@contextmanager
def _lock(path, *, batch=True):
    import fcntl
    pid = os.getpid()
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK
    with _GUARD:
        fd = os.open(path, flags | (os.O_DIRECTORY if batch else 0))
        _LOCKS.add(fd)
    try:
        def check():
            if pid != os.getpid() or fd not in _LOCKS:
                raise ValueError("inherited batch action")
            st = path.lstat()
            if path.resolve() != path or not os.path.samestat(os.fstat(fd), st):
                raise ValueError("changed or unsafe batch namespace")
            if batch and (st.st_uid != os.geteuid() or st.st_mode & 0o022):
                raise ValueError(
                    f"changed or unsafe batch namespace {path} (mode {stat.S_IMODE(st.st_mode):04o}): "
                    "use a directory owned by the effective user without group or other write "
                    "(0700 preferred); verify ownership and preserve existing records before changing permissions"
                )
            if not batch and (st.st_uid != os.geteuid() or not stat.S_ISREG(st.st_mode)
                              or st.st_nlink != 1 or stat.S_IMODE(st.st_mode) != 0o600):
                raise ValueError("changed or unsafe batch namespace")
            return fd
        fcntl.flock(check(), (fcntl.LOCK_EX if batch else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        check()
        yield check
        check()
    finally:
        if pid == os.getpid():
            with _GUARD:
                _LOCKS.remove(fd)
                os.close(fd)


def _publisher(root, check):
    """No mutable control file and no second attempt on ambiguous publication."""
    try:
        rename = ctypes.CDLL(None, use_errno=True).renameat2
    except (AttributeError, OSError) as exc:
        raise ValueError("immutable batch publication unsupported: renameat2 unavailable") from exc
    rename.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    rename.restype = ctypes.c_int

    def move(src, dst, collision=False):
        fd = check()
        if rename(fd, os.fsencode(src), fd, os.fsencode(dst), 1) == 0:
            if collision:
                raise ValueError("unsafe immutable publication: collision replaced")
            return
        err = ctypes.get_errno()
        if err == errno.EEXIST and collision:
            return
        if err == errno.EEXIST:
            raise FileExistsError(dst)
        raise ValueError(f"immutable batch publication unsupported or failed (errno {err})")

    with tempfile.NamedTemporaryFile(dir=root, delete=False) as a, tempfile.NamedTemporaryFile(
            dir=root, delete=False) as b:
        first, second = Path(a.name), Path(b.name)
        third = root / (".probe-" + os.urandom(16).hex())
        move(first.name, second.name, True)
        move(first.name, third.name)
        for f, path in ((a, third), (b, second)):
            if not os.path.samestat(path.lstat(), os.fstat(f.fileno())):
                raise ValueError("publication probe changed")
            os.unlink(path.name, dir_fd=check())
        os.fsync(check())

    def publish(name, value):
        data = _canonical(value)
        if len(data) > 1 << 20:
            raise ValueError("control record exceeds observation bound")
        check()
        with tempfile.NamedTemporaryFile(dir=root, delete=False) as tmp:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
            path = Path(tmp.name)
            ident = os.fstat(tmp.fileno())
        if (not os.path.samestat(ident, path.lstat()) or _observed(path) != data
                or stat.S_IMODE(ident.st_mode) != 0o600):
            raise ValueError("temporary record changed")
        move(path.name, name)
        os.fsync(check())
        if not os.path.samestat(ident, (root/name).lstat()) or _observed(root/name) != data:
            raise ValueError("control publication changed")
    return publish


def _hash(row):
    return _sha(_canonical(row))


def _same(actual, expected, label):
    if _canonical(actual) != _canonical(expected):
        raise ValueError(f"inconsistent batch {label}")


def _get(path):
    info = path.lstat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError(f"unprotected {path.name}")
    raw = _observed(path)
    row = decode(raw)
    if _canonical(row) != raw:
        raise ValueError(f"noncanonical {path.name}")
    return row


def _hex(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}",value)


def _reserve(root, kind, base, nonce=None):
    return dict(schema="rw195.reserve.1", kind=kind, root=str(root), batch=root.name,
                nonce=os.urandom(32).hex() if nonce is None else nonce, base=base)


def _bound(reserve):
    return _hash(["rw195.bound.1", reserve["base"], _hash(reserve)])


def _pin(root, run, product, deployment):
    if not all(type(k) is str and k.strip() for k in (root.name, run, product, deployment)):
        raise ValueError("invalid pin identity")
    return dict(batch=root.name, run=run, product=product, deployment=deployment)


def _claim(start, pin):
    return dict(schema="rw195.claim.1", start_sha256=_hash(start),
                run=pin["run"], pin_sha256=_hash(pin))


def _store(path, dedicated):
    info = path.lstat()
    if (str(path) != str(path.resolve()) or not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_nlink != 1 or type(dedicated) is not bool):
        raise ValueError("original protected store unavailable")
    return dict(path=str(path), dev=info.st_dev, ino=info.st_ino, dedicated_empty=dedicated)


def _read_chain(root):
    rows = [_get(root/name) if os.path.lexists(root/name) else None for name in _NAMES]
    for path, row in zip(_NAMES, rows):
        if os.path.lexists(root/path) and type(row) is not dict:
            raise ValueError(f"malformed {path}")
    reserve, start, claim, pin = rows
    if pin is not None:
        _same(pin, _pin(root,pin.get("run"),pin.get("product"),pin.get("deployment")), "pin")
    if reserve is None:
        if start is not None or claim is not None or pin is None:
            raise ValueError("incomplete setup: no reservation")
        return rows
    if (reserve.get("kind") not in ("bound", "direct") or not _hex(reserve.get("nonce"))
            or not _hex(reserve.get("base"))):
        raise ValueError("invalid reservation")
    _same(reserve, _reserve(root,reserve["kind"],reserve["base"],reserve["nonce"]), "reservation")
    if start is None:
        raise ValueError("incomplete setup: reserved without start")
    if (set(start) != {"schema","reserve_sha256","product","deployment","store","input","budget","terms"}
            or start["schema"] != "rw195.start.1" or start["reserve_sha256"] != _hash(reserve)
            or not _hex(start["terms"]) or not _hex(start["budget"])):
        raise ValueError("invalid start")
    product, revision = start["product"],start["deployment"]
    if reserve["kind"]=="bound":
        _same(revision, _bound(reserve), "bound revision")
    else:
        _same(reserve["base"], _hash([str(root), product, revision]), "direct revision")
    store = start["store"]
    if store is not None:
        if type(store) is not dict or type(store.get("path")) is not str:
            raise ValueError("invalid store")
        path = Path(store["path"])
        _same(store,_store(path,store.get("dedicated_empty")),"store")
        if store["dedicated_empty"] and (path!=root/"private"/"run.db" or reserve["kind"]!="bound"):
            raise ValueError("invalid birth")
    value = start["input"]
    if value is not None and (type(value) is not dict or set(value)!={"codec","sha256"}
            or value["codec"] not in ("plain-json-v1", _ORDERED) or not _hex(value["sha256"])):
        raise ValueError("invalid input commitment")
    if claim is not None:
        original = _pin(root,claim.get("run"),product,revision)
        _same(claim,_claim(start,original),"claim")
        if pin is not None:
            _same(pin,original,"pin")
    elif pin is not None:
        raise ValueError("pin without matching claim")
    return rows


_ORDERED = "ordered-json-v2"


def _ordered(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()


def _input_schema(declared):
    """Match a stored schema-3 input declaration without running any input hook.

    This only reads the type of the already bound definition. Native admission
    and the release pin still govern what may be stored or resumed.
    """
    from datetime import date, datetime, time
    from decimal import Decimal
    from enum import Enum
    from types import UnionType
    from typing import Annotated, Any, Literal, Union, get_args, get_origin
    from pydantic import BaseModel

    if declared is None or declared is Any:
        return ["json"]
    origin, args = get_origin(declared), get_args(declared)
    if origin is Annotated:
        return _input_schema(args[0])
    if origin is Literal:
        return ["literal", list(args)]
    if origin in (Union, UnionType):
        return ["union", *map(_input_schema, args)]
    if origin is tuple and args:
        if len(args) == 2 and args[-1] is Ellipsis:
            return ["tuple-var", _input_schema(args[0])]
        return ["tuple", *map(_input_schema, args)]
    if origin is list and len(args) == 1:
        return ["list", _input_schema(args[0])]
    if origin is dict and len(args) == 2 and args[0] is str:
        return ["dict", _input_schema(args[1])]
    if isinstance(declared, type):
        name = f"{declared.__module__}.{declared.__qualname__}"
        if declared is dict or declared is list:
            return ["json", name]
        if declared in (type(None), bool, int, float, str, Decimal, date, datetime, time):
            return [name]
        if issubclass(declared, Enum):
            return ["enum", name, [[k, v.value] for k, v in declared.__members__.items()]]
        if issubclass(declared, BaseModel):
            return ["model", name, [
                [k, _input_schema(field.annotation), field.is_required()]
                for k, field in declared.model_fields.items()
            ]]
    raise ValueError("unsupported native input declaration")


def _identical_projection(schema, value):
    """Sufficient for identity, not a second validation or conversion."""
    from typing import Any, Annotated, Literal, get_args, get_origin
    if schema is None or schema is Any or schema is type(value):
        return True
    origin, args = get_origin(schema), get_args(schema)
    if origin is Annotated:
        from pydantic import Strict
        return (all(type(a) is Strict for a in args[1:])
                and _identical_projection(args[0], value))
    if origin is Literal:
        return any(type(a) is type(value) and _ordered(a) == _ordered(value) for a in args)
    if origin is list and len(args) == 1 and type(value) is list:
        return all(_identical_projection(args[0], v) for v in value)
    if origin is dict and len(args) == 2 and args[0] is str and type(value) is dict:
        return all(_identical_projection(args[1], v) for v in value.values())
    # Unions include a native branch index. Models, coercions and other
    # validation/encoding projections cannot be inferred from the caller.
    return False


def _commit(value, source):
    """Capture plain input once. Only the returned observation may be admitted."""
    memo = {}
    def capture(x):
        if x is None or type(x) is str or type(x) is int or type(x) is bool or type(x) is float:
            return x
        if type(x) is not dict and type(x) is not list:
            raise TypeError
        key = id(x)
        if key in memo:
            if memo[key] is None:
                raise ValueError("cyclic input")
            return memo[key]
        memo[key] = None
        if type(x) is list:
            row = [capture(v) for v in x]
        else:
            row = {}
            for k, v in x.items():
                if type(k) is not str:
                    raise TypeError
                row[k] = capture(v)
        memo[key] = row
        return row

    if source.raw is None:
        try:
            observed = capture(value)
            if _identical_projection(source.options["input_type"], observed):
                return observed, dict(codec=_ORDERED, sha256=_sha(_ordered(observed)))
        except (RecursionError, TypeError, ValueError):
            pass
    return value, None


def _start(root, factory, reserve, commitment, dedicated, terms):
    rt = factory.runtime
    product,revision = str(factory.reviewed),rt.deployment_revision
    b,c = rt.budget, rt.composition
    budget = _hash([b.turns,b.dispatches,list(b.named.items()),b.deadline_seconds])
    scope = [reserve["kind"],str(root),root.name,product,revision,*terms,sorted(rt.agent_bindings),
             0 if c is None else c.capacity,0 if c is None else c.max_bytes]
    store = _store(rt.store.path,dedicated) if type(rt.store) is rw.SQLiteStore else None
    return dict(schema="rw195.start.1", reserve_sha256=_hash(reserve), product=product,
                deployment=revision, store=store, input=commitment, budget=budget, terms=_hash(scope))


def _bind_chain(root, factory, rows, terms=None, *, audit=True):
    reserve, start, claim, pin = rows
    if start is not None:
        direct = reserve["kind"] == "direct"
        expected = _start(root,factory,reserve,start["input"],
                          bool(start["store"] and start["store"]["dedicated_empty"]),
                          [None]*6 if direct or terms is None else terms)
        if not direct and terms is None:
            # Prepared direct reader: the bound revision commits the original
            # authority and order. Only the issuer can re-derive its full terms.
            expected["terms"]=start["terms"]
        _same(start,expected,"start binding")
    if pin is not None:
        _same(pin,_pin(root,pin["run"],str(factory.reviewed),factory.runtime.deployment_revision),"pin")
        if audit:
            _audit(factory,pin["run"])


def _audit(factory, rid):
    record = factory.audit(rid)
    if (record["recorded_deployment"]!=factory.runtime.deployment_revision
            or not record["matches_binding"] and not factory.product.describe()["opaque"]):
        raise ValueError("different durable product")
    family = factory.inspect(rid).get("family")
    if family is not None and family["root"] != rid:
        raise ValueError("not an original root")


def _quiet(factory, rid, start):
    store = factory.runtime.store
    _audit(factory,rid)
    head = store.inspect(rid)
    if head["revision"] not in (0,1) or head["phase"]!="ready" or head["holds"]:
        raise ValueError("not a quiet initial head")
    family = None
    if head.get("family") is not None:
        family = store.audit_family(rid)
        if (family["root"]!=rid or family["epoch"]!=1 or family["revision"]!=0
                or family["linked_runs"]!=1 or len(family["members"])!=1
                or family["entries"] or family["managed_holds"] or family["body_count"]
                or family["seals"] or family["pulls"]):
            raise ValueError("not the original quiet family")
    history = list(store.history(rid,after=-1))
    if head["revision"] == 1 and len(history) == 1:
        history.extend(store.history(rid,after=0))
    if [n for n,row in history]!=list(range(head["revision"]+1)):
        raise ValueError("incomplete initial history")
    first = history[0][1]
    events = first["events"]
    slot = first["original"]
    declaration = first["definition"]
    # Native manifests and stored input envelopes retain insertion order.
    # This check does not grant continuation or replace the native open.
    runtime = factory.runtime
    _same(first["manifest"],_sha(_ordered(declaration)),"native manifest")
    if type(slot) is not dict or set(slot) != {"slot", "envelope"} or slot["slot"] != ["input"]:
        raise ValueError("invalid native input slot")
    envelope = slot["envelope"]
    if (type(envelope) is not dict or set(envelope) != {"format", "schema", "payload", "sha256"}
            or type(envelope["format"]) is not int or envelope["format"] != 1):
        raise ValueError("invalid native input envelope")
    payload_hash = _sha(_ordered(envelope["payload"]))
    _same(envelope["sha256"], payload_hash, "native input")
    _same(declaration["bindings"],{k:v.declaration("scope" in declaration)
                                   for k,v in runtime.agent_bindings.items()},"native bindings")
    # A policy revision alone does not identify the effective permissions.
    # Compare the public rule declarations without evaluating a predicate.
    definition = factory.product.native().freeze()
    _same(declaration["input"], _input_schema(definition.input_type), "declared input schema")
    _same(envelope["schema"], declaration["input"], "native input schema")
    if start["input"] is not None:
        if not _identical_projection(definition.input_type, envelope["payload"]):
            raise ValueError("incompatible input projection")
        _same(start["input"], dict(codec=_ORDERED, sha256=payload_hash), "input")
    effective = runtime.effective_scope(definition)
    _same(declaration.get("scope"),None if effective is None else effective.dump(),"native scope")
    policy = runtime.policy
    if policy is not None:
        def ref(callback):
            if callback is not None:
                return [getattr(callback,"__module__",type(callback).__module__),
                        getattr(callback,"__qualname__",type(callback).__qualname__)]
        policy_view = dict(revision=policy.revision,permits=sorted(policy.permits),
                           prohibits=sorted(policy.prohibits),approvals=dict(policy.approvals),
                           timeout=policy.approval_timeout,
                           rules=[[r.selector,r.disposition,r.requirement,r.approval_timeout,ref(r.when)]
                                  for r in policy.rules])
        if any(isinstance(node,rw.Schedule) for node in definition.actions.values()):
            policy_view["refusal_scopes"] = [r.refusal_scope for r in policy.rules]
        _same(declaration["policy"],policy_view,"native policy")
    if (declaration["deployment"]!=runtime.deployment_revision
            or declaration["workflow_revision"]!=factory.reviewed
            or declaration["retain"] is not runtime.retain_across_waits
            or declaration["unresolved"]!=runtime.unresolved_effects
            or declaration["utc_bound"]!=store.utc_error_bound
            or (declaration["policy"] is None)!=(runtime.policy is None)
            or runtime.policy is not None and declaration["policy"]["revision"]!=runtime.policy.revision):
        raise ValueError("different native declaration")
    turns,dispatches,named,deadline = declaration["budget"]
    _same(_hash([turns,dispatches,list(named.items()),deadline]),start["budget"],"native grant")
    _same(first["ledger"],dict(turns=0,dispatches=0,named={k:0 for k in named}),"native debit")
    if (first["node"]!=declaration["initial"]
            or first["state"]!="ready" or first["phase"]!="ready"
            or first["effect"]!="not_dispatched" or first["cleanup"]!="not_required"
            or any(first[k] for k in ("holds","resources","tombstones","submissions","settlements","receipts",
                       "recovery_requested","continue_requested","terminate_requested","callback_pending",
                       "callback_released","validation_conflict","cancel_requested","entered","reconcile"))
            or any(first[k] is not None for k in ("activation_id","entry_status","capture","requirement",
                       "approval_timeout","request","decision","wait_expiry","failure","observed","semantic",
                       "event","refusal","evidence","terminal","effective","requested_disposition"))
            or [e["kind"] for e in events]!=["run.started","value.recorded"]
            or any(e["operation_id"] is not None for e in events)
            or len(first["values"])!=1 or first["values"][0]["producer_kind"]!="input"
            or first["values"][0]["value_id"]!=first["value_id"]):
        raise ValueError("not an untouched native start")
    def same_native(actual, expected, label):
        if _ordered(actual) != _ordered(expected):
            raise ValueError(f"inconsistent batch {label}")
    same_native(first["value"], slot, "original input")
    same_native(first["occurrences"], {first["value_id"]:slot}, "initial occurrence")
    if len(history)==2:
        parked = history[1][1]
        extra = parked["events"][2:]
        if (len(extra)!=1 or extra[0]["kind"]!="run.parked" or extra[0]["sequence"]!=3
                or extra[0]["operation_id"] is not None or extra[0]["run_id"]!=rid
                or set(extra[0]["data"])!={"utc"}):
            raise ValueError("not a park-only prefix")
        same_native(parked,dict(first,events=[*events,*extra],clock=parked["clock"]),"park delta")
    same_native(store.payload(rid),history[-1][1],"current head")
    return _ordered([head,history,family])


def _repair(root, factory, rows, check, publish, *, bound):
    reserve,start,claim,_ = rows
    store = factory.runtime.store
    if (not start or not start["store"] or factory.product.describe()["opaque"]
            or reserve["kind"]=="bound" and not bound):
        raise ValueError("no authenticated initial reference")
    if start["input"] is not None and start["input"]["codec"] != _ORDERED:
        raise ValueError("legacy input commitment cannot reconstruct a missing reference")
    if claim is None:
        if not (bound and start["store"]["dedicated_empty"] and start["input"]):
            raise ValueError("unclaimed start without dedicated birth")
        page=store.page("runs",limit=1)
        if page["total"]!=1 or len(page["items"])!=1 or page["next_cursor"] is not None:
            raise ValueError("no unique visible original root; never restart")
        rid=page["items"][0]
    else:
        rid=claim["run"]
    # Non-driving conflict check only, on the frozen schema-3 lock namespace.
    # The trusted deployment must exclude out-of-protocol controllers. Never
    # create a lock, open a writer or infer native authority from flock.
    with ExitStack() as stack:
        def observe(key):
            path=store.path.with_name(store.path.name+".locks")/(_sha(key.encode())+".lock")
            stack.enter_context(_lock(path,batch=False))
        if store.inspect(rid).get("family") is not None:
            observe("rw16:owner:"+_sha(rid.encode()))
        observe(rid)
        first=_quiet(factory,rid,start)
        if first!=_quiet(factory,rid,start) or claim is None and page!=store.page("runs",limit=1):
            raise ValueError("unstable original root")
        _same(rows,_read_chain(root),"repair inputs")
        pin=_pin(root,rid,start["product"],start["deployment"])
        if claim is None:
            publish("root.claim",_claim(start,pin))
        publish("root.json",pin)
        _same(_read_chain(root)[3],pin,"repaired reference")
    raise ValueError("reference repaired, explicit resume required")


def _choose(new,decision,cancel):
    if new and (decision is not None or cancel) or decision is not None and cancel:
        raise ValueError("choose one owner action")


def _fresh(root):
    if any(os.path.lexists(root/name) for name in _NAMES):
        raise FileExistsError("batch already prepared, inspect original evidence")


async def _drive(root, managed, check, publish, reserve, terms, dedicated, initial, validate, limit):
    check()
    if reserve["kind"]=="bound" and _sha(_observed(root/"order.json"))!=terms[2]:
        raise ValueError("order changed before start")
    if any(os.path.lexists(root/name) for name in _NAMES[1:]):
        raise FileExistsError("conflicting start records")
    factory=managed.factory
    initial, commitment = _commit(initial, factory.product.source)
    start=_start(root,factory,reserve,commitment,dedicated,terms)
    _same(_get(root/"root.reserve"),reserve,"reservation")
    publish("root.start",start)
    _same(_read_chain(root),[reserve,start,None,None],"start records")
    def remember(run):
        pin=_pin(root,run,start["product"],start["deployment"])
        publish("root.claim",_claim(start,pin))
        publish("root.json",pin)
        _same(_read_chain(root),[reserve,start,_claim(start,pin),pin],"new reference")
    # No persisted record is treated as a fresh launch privilege.
    check()
    return await managed.start(initial,on_start=remember,validate=validate,limit=limit)


async def _continue(managed, key, decision, cancel, validate, limit, check_request):
    if cancel:
        return await managed.cancel(key)
    if decision is None:
        return await managed.resume(key,validate=validate,limit=limit)
    return await managed._act(managed.open(key),validate=validate,limit=limit,
                              manual=(*decision,check_request))


def _definition(fn):
    """Verify an installed top-level callback against its source, without evaluating it."""
    module=inspect.getmodule(fn)
    if (not inspect.isfunction(fn) or module is None or getattr(module,fn.__name__,None) is not fn
            or fn.__qualname__ != fn.__name__ or fn.__closure__ or fn.__kwdefaults__
            or any(x is not None for x in (fn.__defaults__ or ()))):
        raise ValueError("expected installed module-level declaration")
    source=_observed(Path(module.__file__))
    compiled=compile(source,fn.__code__.co_filename,"exec",dont_inherit=True)
    matches=[c for c in compiled.co_consts if inspect.iscode(c) and c.co_name==fn.__name__]
    if matches!=[fn.__code__]:
        raise ValueError("live declaration differs from installed source")
    return [fn.__module__, fn.__name__, _sha(source)]


@dataclass(frozen=True,slots=True)
class Specialization:
    """Values returned by the authorized validator, with all charged limits explicit."""
    profile: str
    limits: dict
    args: tuple
    environment: dict


@dataclass(frozen=True,slots=True)
class Deployment:
    """External grant for an installed validator, template and native runtime builder.

    The digest is supplied by the deployment authority before any order is
    received. Signature verification or distribution of that digest remains
    external to the SDK. Trusting an arbitrary digest from the order is unsafe.
    """
    permit: Path
    digest: str
    release: str
    validator: object
    template: object
    runtime: object
    workspace: bool = False

    @classmethod
    def recipe(cls, namespace, *, validator, template, runtime, initial, validate, check_request,
               report, workspace=False):
        """A dormant installed application. All permission still comes from an outside issuer.

        The initial callback is invoked on first entry only. Validation reads the
        current packet or native request and receives the actual root as context.
        """
        if (not re.fullmatch("[A-Z][A-Z0-9_]*_",namespace) or type(workspace) is not bool
                or type(report) is not Report):
            raise ValueError("reviewed namespace, storage boundary and Report required")
        terms = (validator, template, runtime, initial, validate, check_request)
        if not all(callable(x) for x in terms):
            raise TypeError("missing deployment role")
        return _Recipe(cls, namespace, *terms, report, workspace)

    @staticmethod
    def proposal(release, sources, *, validator, template, runtime, profiles, limits,
                 ceilings, workspace=False):
        """Build a proposal for independent review. This method never installs an authority."""
        def pin(ref):
            module, symbol = ref.split(".")
            if not module.isidentifier() or not symbol.isidentifier():
                raise ValueError("require module.function in the installed application")
            return [module,symbol,_sha(_observed(Path(sources)/(module+".py"),16<<20))]
        if not re.fullmatch("[0-9a-f]{64}",release) or type(workspace) is not bool:
            raise ValueError("invalid release")
        if not profiles or any(type(v) is not str or not v for v in profiles) or len(set(profiles))!=len(profiles):
            raise ValueError("explicit unique profiles required")
        return decode(_canonical(dict(release=release, validator=pin(validator),template=pin(template),
                        runtime=pin(runtime),workspace=workspace,profiles=list(profiles),
                        limits=limits,ceilings=ceilings)))

    @classmethod
    def from_environment(cls, namespace, validator, template, runtime, *, workspace=False):
        """Only for trusted, isolated launchers that control the full environment."""
        if not re.fullmatch("[A-Z][A-Z0-9_]*_", namespace):
            raise ValueError("explicit launcher namespace required")
        return cls(Path(os.environ[namespace+"PERMIT"]), os.environ[namespace+"PERMIT_SHA256"],
                   os.environ[namespace+"ID"], validator, template, runtime, workspace)

    def _grant(self):
        raw=_observed(self.permit)
        if _sha(raw)!=self.digest:
            raise ValueError("deployment permit changed")
        g=decode(raw)
        required={"release","template","validator","runtime","profiles","limits","ceilings","workspace"}
        if (type(g) is not dict or set(g)!=required or g["release"]!=self.release
                or type(self.release) is not str or not re.fullmatch("[0-9a-f]{64}",self.release)
                or type(g["profiles"]) is not list or not all(type(p) is str and p for p in g["profiles"])
                or type(self.workspace) is not bool or self.workspace is not g["workspace"]
                or any(g[k]!=_definition(getattr(self,k)) for k in ("template","validator","runtime"))):
            raise ValueError("deployment scope requires new review")
        return g

    def authorize(self, profile):
        if profile not in self._grant()["profiles"]:
            raise ValueError("profile outside reviewed deployment")

    def specialize(self, root, order=None):
        """Prepare only. A later standalone invocation uses the direct protocol."""
        with self._prepare(root,order,driving=False,repair=False) as binding:
            return binding[0]

    @contextmanager
    def _prepare(self, root, order, *, driving, repair):
        root=Path(root).absolute()
        if root.resolve()!=root:
            raise ValueError("indirect root")
        new=order is not None
        file=root/"order.json"
        if new:
            g=self._grant()
            raw=_canonical(order)
            order=decode(raw)
            view=self._view(order,raw,g)
            root.mkdir(mode=0o700, parents=True, exist_ok=False)
            parent=os.open(root.parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        with _lock(root) as check:
            publish=None
            reserve=None
            if new:
                _fresh(root)
                publish=_publisher(root,check)
                publish("order.json",order)
            else:
                rows=_read_chain(root)
                reserve,start,claim,pin=rows
                if pin is None:
                    if not repair or start["store"] is None:
                        raise ValueError("missing pin: explicit verified repair only")
                    publish=_publisher(root,check)
                g=self._grant()
                order=_get(file)
                raw=_canonical(order)
                view=self._view(order,raw,g)
            check()
            blueprint=self.template(root,*view.args)
            if type(blueprint) is not Blueprint or blueprint.raw is not None:
                raise ValueError("require inspectable reviewed template")
            built=blueprint.build(durable=True)
            namespace=None
            if self.workspace:
                from ..infra.material import Workspace
                namespace=(Workspace.initialize if new else Workspace.namespace)(root/"private")
            base=_hash(dict(authority=self.digest,root=str(root),order=_sha(raw),
                            profile=view.profile,environment=view.environment,namespace=namespace,
                            product=built.identity))
            terms=[self.digest,self.release,_sha(raw),view.profile,_hash(view.environment),namespace]
            if _canonical(order)!=raw or _observed(file)!=raw:
                raise ValueError("template changed order")
            if new and driving:
                reserve=_reserve(root,"bound",base)
                _fresh(root)
                publish("root.reserve",reserve)
            revision=base
            if reserve and reserve["kind"]=="bound":
                _same(reserve["base"],base,"deployment")
                revision=_bound(reserve)
            if not new:
                reference=pin or start
                if reference["product"]!=built.identity or reference["deployment"]!=revision:
                    raise ValueError("root, product or reviewed deployment changed")
            check()
            private=root/"private"/"run.db"
            fresh=new and driving and not os.path.lexists(private)
            runtime=self.runtime(root,*view.args,revision,new=new)
            self._validate_runtime(runtime,revision,g["ceilings"])
            if _observed(file)!=raw or _canonical(order)!=raw:
                raise ValueError("order changed during specialization")
            factory=Factory(built,runtime,reviewed=built.identity)
            dedicated=False
            if fresh and type(runtime.store) is rw.SQLiteStore and runtime.store.path==private:
                page=runtime.store.page("runs",limit=1)
                dedicated=page["total"]==0 and not page["items"] and page["next_cursor"] is None
            if not new:
                _same(_read_chain(root),rows,"binding inputs")
                _bind_chain(root,factory,rows,terms)
                if pin is None:
                    _repair(root,factory,rows,check,publish,bound=True)
            check()
            yield factory,check,publish,reserve,terms,dedicated,None if new else pin["run"]

    def _view(self,order,raw,g):
        if _canonical(order)!=raw:
            raise ValueError("noncanonical order")
        view=self.validator(order)
        if type(view) is not Specialization or type(view.profile) is not str or view.profile not in g["profiles"]:
            raise ValueError("profile outside reviewed deployment")
        _bounded(view.limits,g["limits"])
        if (_canonical(order)!=raw or type(view.args) is not tuple or type(view.environment) is not dict):
            raise ValueError("validator changed order or returned invalid effective settings")
        return view

    async def action(self, root, order, *, initial, validate, check_request, report,
                     decision=None, cancel=False, limit=None):
        """Run one action; a recovered reference always stops before driving."""
        return await self._action(root,order,initial,False,validate,check_request,report,
                                  decision,cancel,limit)

    async def _action(self,root,order,initial,defer,validate,check_request,report,decision,cancel,limit):
        new=order is not None
        _choose(new,decision,cancel)
        root=Path(root).absolute()
        with self._prepare(root,order,driving=True,repair=decision is None and not cancel) as binding:
            factory,check,publish,reserve,terms,dedicated,run=binding
            managed=factory.managed()
            if new:
                if any(os.path.lexists(root/name) for name in _NAMES[1:]):
                    raise FileExistsError("conflicting preparation")
                value=initial() if defer else initial
                view=await _drive(root,managed,check,publish,reserve,terms,dedicated,value,validate,limit)
            else:
                view=await _continue(managed,run,decision,cancel,validate,limit,check_request)
            check()
            return report.publish(root,factory,view,validate)

    @staticmethod
    def _validate_runtime(rt,revision,caps):
        if (type(rt) is not rw.Runtime or rt.store is None or rt.deployment_revision!=revision
                or rt.unresolved_effects!="hold" or rt.retain_across_waits
                or set(caps)!={"turns","dispatches","named","capacity","bytes","bindings"}
                or sorted(rt.agent_bindings)!=caps["bindings"]):
            raise ValueError("runtime differs from reviewed deployment")
        c=rt.composition
        for k in ("turns","dispatches","capacity","bytes"):
            v=(getattr(rt.budget,k) if k in ("turns","dispatches") else
               0 if c is None else c.capacity if k=="capacity" else c.max_bytes)
            if type(caps[k]) is not int or v>caps[k]:
                raise ValueError("outside runtime ceiling "+k)
        _bounded(dict(rt.budget.named),caps["named"],subset=True)


def _bounded(actual, ceilings, *, subset=False):
    if (type(actual) is not dict or type(ceilings) is not dict
            or (not subset and actual.keys()!=ceilings.keys())
            or any(k not in ceilings or type(v) is not int or type(ceilings[k]) is not int
                   or not 0<=v<=ceilings[k] for k,v in actual.items())):
        raise ValueError("outside reviewed limits")


def family_history(store, run_id, *, bound=None):
    """Reconstruct a quiescent family from original storage, never a report or sidecar."""
    if bound is not None and (store is not bound.runtime.store or not bound.audit(run_id)["matches_binding"]):
        raise ValueError("different durable product")
    head=store.inspect(run_id)
    if head.get("format_supported") is False:
        raise ValueError("unsupported durable history")
    if head.get("family") is None:
        audit=head
        states=[store.payload(run_id)]
        if states[0]["run_id"]!=run_id or head!=store.inspect(run_id):
            raise ValueError("unstable or different history")
    else:
        audit=store.audit_family(run_id)
        states=[store.payload(m["run_id"]) for m in audit["members"] if m["born"]]
        if run_id!=audit["root"] or states[0]["run_id"]!=run_id or audit!=store.audit_family(run_id):
            raise ValueError("unstable or different family")
    traces=[dict(run=p["run_id"], node=p["node"], state=p["state"], holds=p["holds"],
                 cleanup=p["cleanup"], charges=p["ledger"], settlements=p["settlements"],
                 receipts=p["receipts"], events=[e for e in p["events"] if e["kind"] in
                 ("chart.event_processed","acp.closed","acp.turn","run.ended")]) for p in states]
    return audit,states,traces


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    """Detached, private native observations at one owner boundary. No decision authority."""
    root: str
    status: rw.RunStatus
    requests: tuple
    budget: dict
    value: object = field(repr=False)

    def report(self, wait, audit):
        outcome=self.status.result
        requests=[asdict(q) for q in self.requests]
        state=(outcome.outcome.value if outcome else self.status.state.value).upper()
        if requests:
            state=wait.get(requests[0]["node"],state)
        if self.status.holds or ("members" in audit and audit["managed_holds"]):
            state="RECONCILING"
        return dict(run=self.root,state=state,packet=self.value,budget=self.budget,requests=requests,
                    native_state=self.status.state.value, native_outcome=outcome.outcome.value if outcome else None,
                    reason=outcome.reason if outcome else None, holds=list(self.status.holds),
                    version=audit["revision"], audit=audit)


@dataclass(frozen=True,slots=True)
class Managed:
    """Single-shot durable operations. Open the native context for longer ownership."""
    factory: Factory

    def __post_init__(self):
        rt=self.factory.runtime
        if (rt.store is None or rt.retain_across_waits
                or any(p.session_scope!="operation" for p in rt.agent_bindings.values())):
            raise ValueError("use explicit native ownership for ephemeral or retained deployments")

    def inspect(self, root):
        if not self.factory.audit(root)["matches_binding"]:
            raise ValueError("wrong history for managed inspection")
        return self.factory.inspect(root)

    def open(self, root):
        return self.factory.open(root)

    async def start(self, value, *, on_start=None, validate=None, limit=None):
        return await self._act(self.factory.start(value), on_start=on_start, validate=validate, limit=limit)

    async def resume(self, root, *, validate=None, limit=None):
        return await self._act(self.open(root),validate=validate,limit=limit)

    async def cancel(self, root):
        return await self._act(self.open(root),cancel=True)

    async def submit(self, root, request, *, approve, source):
        return await self._act(self.open(root), decision=(request,approve,source), drive=False)

    async def decide(self, root, request, *, approve, source, validate=None, limit=None):
        return await self._act(self.open(root), decision=(request,approve,source),
                               validate=validate, limit=limit)

    async def _act(self, run, *, decision=None, cancel=False, validate=None, on_start=None,
                   drive=True, limit=None, manual=None):
        async with run:
            try:
                if on_start is not None:
                    on_start(run.run_id)
                if cancel:
                    run.cancel()
                else:
                    if validate is not None:
                        validate(run.application_state.value)
                    if manual is not None:
                        key,answer,check_request=manual
                        matches=[q for q in run.requests if q.request_id==key]
                        if len(matches)!=1 or answer not in ("yes","no"):
                            raise ValueError("wrong or expired decision")
                        check_request(matches[0])
                        decision=(matches[0],answer=="yes","manual")
                    if decision is not None:
                        request,approve,source=decision
                        submit_decision(run,request,approve=approve,source=source)
                status=await run.advance(max_activations=limit) if drive else run.status
                return RunSnapshot(run.run_id,status,tuple(run.requests),run.family_budget or run.budget,
                                   run.application_state.value)
            finally:
                if run.status.result is None:
                    await run.park()

    async def invoke(self, root, *, new, initial, validate, check_request, decision=None,
                     cancel=False, limit=None):
        """Single-root file adapter. Each decision requires the current native request ID."""
        _choose(new,decision,cancel)
        root=Path(root).absolute()
        with _lock(root) as check:
            if new:
                _fresh(root)
                publish=_publisher(root,check)
                base=_hash([str(root),str(self.factory.reviewed),self.factory.runtime.deployment_revision])
                reserve=_reserve(root,"direct",base)
                publish("root.reserve",reserve)
                return await _drive(root,self,check,publish,reserve,[None]*6,False,initial,validate,limit)
            rows=_read_chain(root)
            _bind_chain(root,self.factory,rows)
            if rows[3] is None:
                if decision is not None or cancel or rows[2] is None:
                    raise ValueError("missing exact pin")
                _repair(root,self.factory,rows,check,_publisher(root,check),bound=False)
            check()
            return await _continue(self,rows[3]["run"],decision,cancel,validate,limit,check_request)


def history(root, *, bound=None, store="private/run.db", pending=None, unresolved=None):
    """Unbound reads verify native declarations, never current deployment authority."""
    root=Path(root).absolute()
    if root!=root.resolve():
        raise ValueError("indirect batch")
    rows=_read_chain(root)
    pin=rows[3]
    if pin is None:
        raise ValueError("missing pin; no passive repair")
    if bound is not None:
        _bind_chain(root,bound,rows,audit=False)
    reader=bound.runtime.store if bound else rw.SQLiteStore(root/store,create=False)
    if rows[1] and rows[1]["store"] and str(reader.path)!=rows[1]["store"]["path"]:
        raise ValueError("different store")
    audit,states,traces=family_history(reader,pin["run"],bound=bound)
    contract=states[0]["definition"]
    if (contract["workflow_revision"],contract["deployment"])!=(pin["product"],pin["deployment"]):
        raise ValueError("inconsistent run declaration")
    if unresolved is not None and pending is not None:
        value=states[0]["value"]["envelope"]["payload"]
        for child in states[1:]:
            row=pending(root,value,child)
            if row is not None:
                unresolved.append(row)
    return audit,states[0],traces


@dataclass(frozen=True,slots=True)
class Report:
    """Publish private observations. A projection file can never authorize an action."""
    wait: dict
    pending: object = None
    extend: object = None
    render: object = None

    def __post_init__(self):
        if type(self.wait) is not dict or any(type(k) is not str or type(v) is not str or not v
               or v.upper() in {"COMPLETED","SUCCESS","ACCEPTED","APPROVED"} for k,v in self.wait.items()):
            raise ValueError("pending work cannot display as complete")
        object.__setattr__(self,"wait",MappingProxyType(dict(self.wait)))

    def publish(self,root,factory,view,validate):
        unresolved=[]
        audit,cold,traces=history(root,bound=factory,pending=self.pending,unresolved=unresolved)
        validate(view.value)
        if (view.root!=cold["run_id"] or
                _canonical(view.value)!=_canonical(cold["value"]["envelope"]["payload"])):
            raise ValueError("cold state disagreement")
        summary=view.report(dict(self.wait),audit)
        summary.update(plan=(cold.get("plan") or {}).get("summary"),unresolved=unresolved)
        if self.extend is not None:
            extra=self.extend(read(root/"order.json"),deepcopy(summary))
            if type(extra) is not dict or (summary.keys() & extra.keys())-{"state"}:
                raise ValueError("reserved native evidence field")
            if "state" in extra and (summary["state"]!="COMPLETED" or not extra["state"]):
                raise ValueError("only a completed display state can be qualified")
            summary.update(extra)
        save(root/"trace.json",traces)
        save(root/"summary.json",summary)
        if self.render is not None:
            save(root/"review.html",self.render(root,deepcopy(summary)).encode())
        return summary


@dataclass(frozen=True,slots=True)
class Operator:
    """CLI integration for trusted local orders. Owns a launch lock, never a workflow."""
    work: Path
    starts: tuple
    events: tuple = ("resume","decide","cancel","status")

    def parser(self, extra):
        p=argparse.ArgumentParser()
        subs=p.add_subparsers(required=True,dest="action")
        for verb in dict.fromkeys((*self.starts,*self.events,*extra)):
            cmd=subs.add_parser(verb)
            if verb in self.starts+self.events or extra[verb] is not None and getattr(extra[verb],"batch",True):
                cmd.add_argument("batch")
            if verb=="decide":
                cmd.add_argument("request_id")
                cmd.add_argument("answer",choices=("yes","no"))
            if verb not in self.events and extra.get(verb):
                extra[verb](cmd)
        return p

    @staticmethod
    def batch(name):
        if not re.fullmatch("[a-z][a-z0-9_-]{0,47}",name):
            raise ValueError("use a lowercase batch ID beginning with a letter, up to 48 characters")
        return name

    @staticmethod
    def run(args, action, *, test):
        import sys
        os.umask(0o077)
        try:
            return test() if args.action=="test" else action(args)
        except Exception as exc:
            print("Factory command failed. Check recorded effects and resource release before retrying.", type(exc).__name__, str(exc), file=sys.stderr)
            return 1

    @staticmethod
    def status(root,show):
        _,cold,_=history(root)
        print("Current durable state",cold["state"],cold["node"],cold.get("managed_holds",cold["holds"]))
        if (root/"summary.json").exists():
            print("Last exported snapshot")
            return show(root, read(root/"summary.json"))
        return 2

    def invoke(self,args,*, resolve, drive, show, status=None, reserved=()):
        import fcntl
        self.batch(args.batch)
        if args.action not in self.starts+self.events or (args.batch in reserved and args.action in self.starts):
            raise ValueError("invalid action or reserved historical batch")
        root=self.work/"batches"/args.batch
        if root.resolve()!=root:
            raise ValueError("unsafe batch directory")
        with (self.work/"production.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            if args.action=="status":
                return status(root) if status else self.status(root,show)
            if args.action in self.starts and os.path.lexists(root):
                last=next((k for k in reversed(("order.json",*_NAMES)) if os.path.lexists(root/k)),None)
                raise FileExistsError(f"batch exists, inspect original evidence; observed {last!r}")
            order=resolve(root,args) if args.action in self.starts else None
            decision=(args.request_id,args.answer) if args.action=="decide" else None
            result=asyncio.run(drive(root,order,decision=decision,cancel=args.action=="cancel"))
            return show(root,result)


@dataclass(frozen=True, slots=True)
class _Recipe:
    deployment: type
    namespace: str
    validator: object
    template: object
    runtime: object
    initial: object
    validate: object
    check_request: object
    report: Report
    workspace: bool

    def describe(self):
        """Read installed terms, without touching an order, permit or run."""
        return dict(namespace=self.namespace, workspace=self.workspace, waiting=dict(self.report.wait),
                    **{key:_definition(getattr(self,key)) for key in ("template","runtime","validator")})

    def authority(self):
        return self.deployment.from_environment(self.namespace,self.validator,self.template,self.runtime,
                                                 workspace=self.workspace)

    def bind(self, root, spec, pin):
        root=Path(root)
        if pin is not None:
            if _canonical(pin)!=_canonical(_get(root/"root.json")) or _canonical(spec)!=_canonical(_get(root/"order.json")):
                raise ValueError("wrong deployment")
            spec=None
        return self.authority().specialize(root,spec)

    def history(self, root, **kw):
        return history(Path(root),pending=self.report.pending,**kw)

    async def action(self, root, spec=None, *, decision=None, cancel=False, limit=None):
        from functools import partial
        root=Path(root).absolute()
        if spec is not None and (decision is not None or cancel) or decision is not None and cancel:
            raise ValueError("choose one owner action")
        return await self.authority()._action(root,spec,self.initial,True,partial(self.validate,root),
                 partial(self.check_request,root),self.report,decision,cancel,limit)

    def operate(self, operator, args, *, resolve, show, reserved=()):
        def authorized(root,command):
            self.authority().authorize(command.action)
            return resolve(root,command)
        return operator.invoke(args,resolve=authorized,drive=self.action,show=show,reserved=reserved)


ManagedRecipe = _Recipe                                  # public name; the class is unchanged
