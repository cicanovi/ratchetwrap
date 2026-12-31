"""Reusable higher-order graph declarations. There is no application driver here.

All transitions are lowered on the actual native source and event. A constructor
takes inert site declarations or other systems. Conversion to a Fragment is a
build-time operation. Context predicates always receive native Context objects.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, fields, replace
from threading import Event
from types import MappingProxyType
from typing import Any, Callable

import ratchetworks as rw
from ..kernel import (Child, Fragment, Graph, Pipeline, Step, Blueprint,
                      fingerprint, pin)
from ..kernel import structure
from .composition import _compatible
from .lifecycle import AgentTurn, ApprovalGate, ConsentPath
from .organization import WorkQueue
from .revision import prove_revision


async def cooperative(worker, *args, **options):
    """Keep a synchronous supervised operation in native custody through cleanup."""
    stop = Event()
    task = asyncio.create_task(asyncio.to_thread(worker, *args, stop=stop, **options))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        stop.set()
        while not task.done():
            try:
                await asyncio.shield(asyncio.gather(task, return_exceptions=True))
            except asyncio.CancelledError:
                continue
        if not task.cancelled():
            task.exception()
        raise


def _part(part):
    if isinstance(part, (Allowance, Quota, Retain, Revision)):
        raise TypeError("a continuation role needs its containing system")
    if not isinstance(part, (Fragment, _Composite)):
        return structure(part).lower()
    body = part.compose() if isinstance(part, _Composite) else part
    if not isinstance(body, Fragment):
        raise TypeError("a Fragment or named system is required")
    return body


def _next(part):
    if set(part.exits) != {"next"} or part.exits["next"][1] != "succeeded":
        raise ValueError("expected one open succeeded exit")
    source, event = part.exits["next"]
    if any(e.source == source and e.on == event and e.when is None for e in part.links):
        raise ValueError("continuation already consumed")
    return source


def _port(n):
    return (getattr(n.action, "input_type", None),
            n.metadata.get("mapped_type", getattr(n.action, "output_type", None)))


def _typed(part, state):
    source = _next(part)
    for n in part.nodes:
        before, after = _port(n)
        if ((n.name == part.entry and before != state)
                or (n.name == source and after != state)):
            raise ValueError(f"{n.name} does not preserve the declared carrier")
    return part


def _gate(g):
    if (not isinstance(g, Fragment) or len(g.nodes) != 1 or type(g.nodes[0].action) is not rw.Gate
            or dict(g.exits) != {k:(g.entry,k) for k in ("approved", "rejected")}):
        raise ValueError("require actual Gate with open approval and rejection")
    return g


class _Composite:
    """Address direct, nested, or custom fragment constituents by named tuple paths."""
    __slots__ = ()

    @property
    def parts(self):
        return tuple((f.name, value) for f in fields(self)
                     if isinstance((value := getattr(self, f.name)), (Fragment, _Composite))
                     or (f.name in ("work","inspect","evaluate","worker")
                         and callable(getattr(value, "__parts__", None))
                         and callable(getattr(value, "compose", None))))

    @property
    def __structure_family__(self):
        return "workflow" if callable(getattr(self, "compose", None)) else "partial"

    def __parts__(self):
        return self.parts

    def __boundary__(self):
        omitted = {"roles"} if isinstance(self, Assembly) else dict(self.parts)
        return tuple((f.name, getattr(self, f.name)) for f in fields(self) if f.name not in omitted)

    def __replace_part__(self, name, new):
        if isinstance(self, Assembly):
            return replace(self, roles=tuple((k, new if k == name else v) for k, v in self.parts))
        return replace(self, **{name:new})

    def at(self, path):
        if not isinstance(path, tuple) or not path:
            raise ValueError("a nonempty role tuple is required")
        current = self
        for role in path:
            if not isinstance(current, _Composite):
                raise ValueError("path continues into a leaf")
            if type(role) is not str or role not in dict(current.parts):
                raise ValueError(f"unknown role {role!r}")
            current = dict(current.parts)[role]
        return current

    def replace(self, path, replacement):
        """Only trusted revised Function leaves with identical declared terms."""
        old = self.at(path)
        if not isinstance(old, Fragment) or not isinstance(replacement, Fragment):
            raise ValueError("replace the individual leaf or explicitly redesign the topology")
        _compatible(old, replacement)
        def changed(current, names):
            head, *tail = names
            child = changed(dict(current.parts)[head], tail) if tail else replacement
            if isinstance(current, Assembly):
                return replace(current, roles=tuple((k, child if k==head else v) for k,v in current.parts))
            return replace(current, **{head: child})
        updated = changed(self, path)
        if isinstance(self, (Cell, Refinement, Batch, SubjectReview, Assembly)):
            updated.compose()
        return updated

    def describe(self):
        """Ordered direct role expansion with paths into the exact native graph."""
        def visit(value, path):
            if isinstance(value, _Composite):
                return dict(path=path, role=type(value).__name__,
                            parts=tuple(visit(child, path+(name,)) for name, child in value.parts))
            if not isinstance(value, Fragment):
                return dict(path=path, structural=structure(value).describe())
            return dict(path=path, entry=value.entry, exits=tuple(value.exits.items()),
                        links=value.links, sites=tuple(dict(
                            site=n.name, occurrence=n.path, ports=_port(n), action=type(n.action).__name__,
                            declaration=n.action, lenses=n.lenses, timeout_origin=n.omitted,
                            revision=n.revision, settings=n.settings,
                            needs=n.needs, provides=n.provides, preserves=n.preserves,
                            metadata=n.metadata, child=n.child.describe() if n.child else None,
                            configuration=getattr(n.action, "configuration", None))
                            for n in value.nodes))
        result = visit(self, ())
        if isinstance(self, (Cell, Refinement, Batch, SubjectReview, Assembly)):
            result["expansion"] = visit(self.compose(), ())
        return result

    def blueprint(self, name):
        """Close only the explicit normal and approved-skip completions."""
        if not isinstance(self, (Cell, Refinement)):
            raise TypeError("compose this part into a containing graph")
        fragment = self.compose()
        graph = Graph().add(fragment).terminal("done")
        for role, (site,event) in fragment.exits.items():
            if role not in ("next","skipped") or event != "succeeded":
                raise ValueError("wire adverse exits explicitly")
            graph.link(site,"done",on=event)
        state = self.state if isinstance(self, Cell) else self.cell.state
        return graph.blueprint(name, input_type=state, output_type=state)

    def place(self, name):
        if not isinstance(self, (Cell, Refinement, Batch, SubjectReview, Assembly)):
            raise TypeError("place this role inside its containing system")
        return self.compose().place(name)


@dataclass(frozen=True, slots=True)
class Scope:
    """Annotate related declarations with one exact carrier and reviewed configuration."""
    state: Any
    revision: str
    subject: Callable | None = None
    timeout: int | None = None

    def __post_init__(self):
        if self.state is None or type(self.revision) is not str or not self.revision:
            raise ValueError("declare state type and a nonempty public revision")

    @property
    def config(self):
        return {"order": self.revision}

    def step(self, name, callback, **metadata):
        return Step(name, callback, self.state, self.state, config=self.config, **metadata)

    def gate(self, name, label, **metadata):
        if self.timeout is None:
            raise ValueError("decision window must be explicit")
        return ApprovalGate(name, subject=self.subject, timeout=self.timeout, label=label,
                            config=self.config, **metadata)

    def guard(self, predicate):
        return pin(predicate, revision="1", config=self.config)

    def agent(self, name, *, binding, prompt, output, integrate, charge, timeout):
        return AgentTurn(name, binding, prompt, self.state, output, timeout=timeout, config=self.config,
                         output_map=integrate, mapped_type=self.state, charges=(charge,))

    def exchange(self, name, channel, *, binding, integrate, charge, timeout):
        """One local AgentTurn with the reviewed exchange schema and addressee."""
        if channel.contract.recipient != binding:
            raise ValueError("different exchange participant")
        mapping = pin(integrate,revision="exchange-1",config=dict(
            channel=fingerprint(channel.contract),binding=binding,
            integration=fingerprint(integrate),order=self.revision))
        return self.agent(name,binding=binding,prompt=channel.disclose,
                          output=channel.contract.schema,integrate=mapping,charge=charge,timeout=timeout)

    def physical(self, name, perform, *, workspace, subject, visit, charge, timeout,
                 result_key=None, released_refusal=None, decline=None):
        """Issue a deterministic attempt in the prepared input; fence only on entry.

        Without a result_key the async worker returns the whole dict. With one,
        the SDK supervises one blocking callback taking (packet, *, stop), and
        merges its result only into that fresh slot. It must return only after
        release. A designated exception class may convey a released refusal.
        Never catch custody failures, cancellation or timeouts as a refusal.
        """
        if (result_key is not None and (type(result_key) is not str or not result_key.strip()
                                       or result_key in ("_ticket",subject,visit))):
            raise ValueError("distinct result key required")
        if released_refusal is not None or decline is not None:
            if (result_key is None or not callable(decline) or type(released_refusal) is not type
                    or not issubclass(released_refusal,Exception) or released_refusal.__module__=="builtins"
                    or issubclass(released_refusal, (OSError,AssertionError))):
                raise ValueError("specific released domain refusal and its handler required together")
        from ..kernel._placement import _Physical, _Placed
        if type(workspace) is _Placed:
            path, parent, workspace = workspace.path, workspace.parent, workspace.workspace
        else:
            if not workspace.placement or workspace.placement[-1] != name:
                raise ValueError("physical site and workspace must agree")
            path, parent = (name,), workspace.placement[:-1]
        if self.state is not dict:
            raise TypeError("physical packet requires dict")
        def prepare(value):
            if result_key is not None and result_key in value:
                raise ValueError("cannot import an earlier result")
            return workspace.prepare(value, visit=value[visit], subject=value[subject])
        async def invoke(value):
            packet = dict(value)
            if packet["_ticket"] != prepare({k:v for k,v in packet.items() if k!="_ticket"})["_ticket"]:
                raise ValueError("stale physical subject or visit")
            with workspace.admit(packet) as attempt:
                if result_key is None:
                    result = await perform(packet)
                else:
                    try:
                        output = await cooperative(perform, packet)
                    except Exception as exc:
                        if released_refusal is None or not isinstance(exc, released_refusal):
                            raise
                        result = decline(packet, exc)
                        if result_key in result:
                            raise ValueError("refusal cannot supply the work result")
                    else:
                        if result_key in packet:
                            raise ValueError("callback wrote a reserved result key")
                        result = {**packet, result_key:output}
                if type(result) is not dict or "_ticket" in result:
                    raise ValueError("invalid supervised output")
                attempt.receipt(result)
                return result
        config = dict(self.config, subject=subject, visit=visit,
                      worker=fingerprint(perform), placement=workspace.placement,
                      claim=workspace.claim, declaration=workspace.declaration)
        if result_key is not None:
            config.update(foreground=result_key, refusal=fingerprint((released_refusal, decline)))
        options = dict(subject=subject, visit=visit, charge=charge, timeout=timeout,
                       result_key=result_key, released_refusal=released_refusal, decline=decline)
        part = Step(name, invoke, dict, dict, config=config,
                    input_map=prepare, charges=(charge,), timeout=timeout)
        if len(path) > 1:
            node = replace(part.nodes[0], path=path)
            part = Fragment(node.name,(node,),(),(),{"next":(node.name,"succeeded")})
        prepare._rw_occurrence = invoke._rw_occurrence = _Physical(
            self, name, perform, workspace, tuple(options.items()), path, parent,
            _Physical.shape(part.nodes[0]))
        return part


@dataclass(frozen=True, slots=True)
class Allowance(_Composite):
    gate: Fragment
    when: Callable
    retain_on_decline: bool = False


@dataclass(frozen=True, slots=True)
class Quota(_Composite):
    gate: Fragment
    update: Fragment
    when: Callable
    on: str = "succeeded"
    interrupted_edit: Callable | None = None

    def _approved(self):
        return ConsentPath(_gate(self.gate), self.update)


@dataclass(frozen=True, slots=True)
class Retain(_Composite):
    """On loss, record once, preserve the incumbent or obtain explicit consent."""
    loss: Fragment
    incumbent: Callable
    consent: Fragment
    skipped: Fragment | None = None
    inspect_incumbent: Callable | None = None

    def _skip(self):
        gate = _gate(self.consent)
        if self.skipped is not None:
            return ConsentPath(gate, self.skipped)
        # An unhandled decline/expiry is intentionally left to native semantics.
        return replace(gate, exits={"next": (gate.entry, "approved")})


@dataclass(frozen=True, slots=True)
class Revision(_Composite):
    edit: Fragment
    charge: str | None = None
    prepare: Fragment | None = None
    capture: Fragment | None = None
    repair: Fragment | None = None
    fixable: Callable | None = None

    @classmethod
    def direct(cls, edit, *, charge=None):
        return cls(edit, charge)

    @classmethod
    def charged(cls, edit, *, charge, capture, prepare=None, repair=None, fixable=None):
        if not charge or capture is None:
            raise ValueError("charged revision requires a named debit and capture")
        return cls(edit, charge, prepare, capture, repair, fixable)

    def __post_init__(self):
        if not isinstance(self.edit, Fragment):
            raise TypeError("expose the literal edit fragment")
        edit = _part(self.edit)
        if _next(edit) != edit.entry or len(edit.nodes) != 1 or type(edit.nodes[0].action) not in (rw.Function, rw.Agent):
            raise ValueError("edit must identify the exact work site")
        if self.charge is not None and edit.nodes[0].metadata.get("charges", ()).count(self.charge) != 1:
            raise ValueError("no matching edit debit")
        if (self.repair is None) != (self.fixable is None) or self.fixable is not None and not callable(self.fixable):
            raise ValueError("provide a repair and its eligibility predicate together")
        if self.capture is not None and (not self.charge or len(self.capture.nodes) != 1):
            raise ValueError("explicit charged edit and exact capture required")
        if self.capture is None and (self.prepare or self.repair or type(edit.nodes[0].action) is rw.Agent):
            raise ValueError("agentic or multi-entry revision requires a capture")

    def _prefix(self):
        return Pipeline(self.prepare, self.edit) if self.prepare is not None else self.edit


@dataclass(frozen=True, slots=True)
class Cell(_Composite):
    """One attempt. Optional roles are absent from the graph when omitted."""
    work: Fragment | _Composite
    state: Any
    inspect: Fragment | _Composite | None = None
    evaluate: Fragment | _Composite | None = None
    initial: Fragment | None = None
    prerequisite: Fragment | None = None
    issue: Callable | None = None
    fallback: Retain | None = None
    finish: Fragment | None = None
    allowance: Allowance | None = None
    quota: Quota | None = None

    @classmethod
    def of(cls, scope, *, work, initial=None, prerequisite=None, inspect=None,
           evaluate=None, finish=None, issue=None, fallback=None, allowance=None, quota=None):
        """Connect typed roles. A plain callable is one state-preserving Function.

        Pass literal fragments for explicit site names, charges, policies or agents.
        A nested system keeps its own declaration, with no implicit entry site.
        """
        if not isinstance(scope, Scope):
            raise TypeError("expected Scope")
        def site(name, role):
            if role is None or isinstance(role,(Fragment,_Composite)):
                return role
            if (name in ("work","inspect","evaluate") and callable(getattr(role,"__parts__",None))
                    and callable(getattr(role,"compose",None))):
                return role
            if not callable(role):
                raise TypeError(f"invalid {name} role")
            return scope.step(name, role)
        if work is None or (issue is None) != (fallback is None):
            raise ValueError("work required, issue and retention go together")
        if fallback is not None and (finish is None or not callable(issue)):
            raise ValueError("retention requires a finish and an issue predicate")
        if (quota or allowance) and (evaluate is None or fallback is None):
            raise ValueError("quota or allowance requires evaluation and retention")
        for role, kind in ((fallback, Retain),(allowance, Allowance),(quota, Quota)):
            if role is not None and not isinstance(role,kind):
                raise TypeError(f"expected {kind.__name__}")
        return cls(site("work",work), scope.state, site("inspect",inspect),
                   site("evaluate",evaluate), site("initial",initial),
                   site("prerequisite",prerequisite), issue, fallback,
                   site("select",finish), allowance, quota)

    def compose(self):
        return _wire(self, None, None)


@dataclass(frozen=True, slots=True)
class Refinement(_Composite):
    cell: Cell
    revision: Revision
    again: Callable

    @classmethod
    def of(cls, cell, *, change, again):
        """A literal direct edit, or an explicit Revision with its exact debit."""
        if not isinstance(cell, Cell) or not callable(again):
            raise TypeError("a cell and explicit revision predicate are required")
        change = change if isinstance(change, Revision) else Revision.direct(change)
        if change.capture is not None and (cell.evaluate is None or cell.fallback is None):
            raise ValueError("charged capture requires evaluation and retention")
        return cls(cell,change,again)

    def compose(self):
        if not callable(self.again):
            raise TypeError("need an explicit revision predicate")
        return _wire(self.cell, self.revision, self.again)


def _wire(cell, revision, again):
    """One pass over declarations. No dynamic token, retry or effect accounting."""
    def stage(item):
        return None if item is None else _typed(_part(item), cell.state)
    before, prerequisite, work, inspect, assess, finish = map(stage, (
        cell.initial, cell.prerequisite, cell.work, cell.inspect, cell.evaluate, cell.finish))
    stages = [p for p in (prerequisite, work, inspect, assess) if p is not None]
    fallback, allowance, quota = cell.fallback, cell.allowance, cell.quota
    if (fallback is None) != (cell.issue is None):
        raise ValueError("explicit loss criterion and fallback required together")
    if (quota or allowance) and not (assess and fallback):
        raise ValueError("quota and allowance need evaluation and explicit loss")
    if revision and revision.capture and not (assess and fallback):
        raise ValueError("charged capture needs evaluation and explicit loss")
    g = Graph()
    outward = {}
    def send(src, target, *, when=None, on="succeeded"):
        return g.link(_next(src), target.entry, when=when, on=on)
    if before:
        g.add(before)
        send(before, stages[0])
    for part in stages:
        g.add(part)
    if finish:
        g.add(finish)
    if fallback:
        if not finish or not callable(fallback.incumbent) or not callable(cell.issue):
            raise ValueError("retention requires eligibility, an issue predicate and a finish")
        loss = stage(fallback.loss)
        skip = fallback._skip()
        g.add(loss).add(skip)
        send(loss, finish, when=fallback.incumbent)
        send(loss, skip)
        if fallback.skipped is None:
            g.link(skip.entry, finish.entry, on="approved")
        else:
            stage(fallback.skipped)
            outward["skipped"] = skip.exits["next"]
    if allowance:
        allow = _gate(allowance.gate)
        if not callable(allowance.when):
            raise ValueError("allowance needs a guard")
        g.add(allow).link(allow.entry, assess.entry, on="approved")
        if allowance.retain_on_decline:
            g.link(allow.entry, finish.entry, on="rejected", when=fallback.incumbent)
            g.link(allow.entry, skip.entry, on="rejected")
        else:
            g.link(allow.entry, loss.entry, on="rejected")
    if revision:
        change = stage(revision._prefix())
        g.add(change)
        if revision.repair:
            repair = stage(revision.repair)
            g.add(repair)
            send(repair, change)
        if revision.capture:
            capture = stage(revision.capture)
            g.add(capture)
    if quota:
        if quota.on not in ("succeeded", "failed") or not callable(quota.when):
            raise ValueError("explicit quota observation required")
        g.add(quota._approved()).link(quota.gate.entry, loss.entry, on="rejected")
        update = stage(quota.update)
        if revision and revision.capture:
            if not callable(quota.interrupted_edit) or quota.on != "succeeded":
                raise ValueError("split quota recovery requires a current-role selector")
            send(update, revision.edit, when=quota.interrupted_edit)
        elif quota.interrupted_edit is not None:
            raise ValueError("cannot resume absent edit")
        send(update, assess)
    for i, part in enumerate(stages):
        if fallback:
            if part is not assess and revision and revision.repair:
                send(part, repair, when=revision.fixable)
            if part is inspect and fallback.inspect_incumbent:
                send(part, finish, when=fallback.inspect_incumbent)
                send(part, skip, when=cell.issue)
            else:
                send(part, loss, when=cell.issue)
        if part is assess:
            if quota:
                send(part, quota.gate, when=quota.when, on=quota.on)
                if quota.on == "failed":
                    send(part, loss, on="failed")
            if fallback:
                send(part, loss, on="exhausted")
        if i+1 < len(stages):
            target = stages[i+1]
            if allowance and target is assess:
                send(part, allow, when=allowance.when)
            send(part, target)
        else:
            if revision:
                send(part, change, when=again)
            if finish:
                send(part, finish)
    if revision:
        if revision.capture:
            send(change, loss, on="exhausted")
            send(change, loss, when=cell.issue)
            if quota:
                send(change, quota.gate, when=quota.when)
            send(change, capture)
            send(capture, stages[0])
        else:
            send(change, stages[0])
    result = g.fragment(dict(next=(finish or stages[-1]).exits["next"], **outward))
    if revision and revision.capture:
        prove_revision(result, entries=tuple(dict.fromkeys((change.entry, revision.edit.entry))),
                       edit=revision.edit.entry, charge=revision.charge, capture=capture.entry,
                       accept=(capture.entry, "succeeded"))
    return result


@dataclass(frozen=True, slots=True)
class Eligible:
    """Stable validated options. The checker raises on failure; never score a refusal."""
    check: Callable
    key: str
    group: str

    def __post_init__(self):
        if (not callable(self.check) or self.key == self.group
                or any(type(k) is not str or not k for k in (self.key,self.group))):
            raise ValueError("declare an eligibility check and distinct key and group fields")

    def ordered(self, rows, *, rank=None):
        rows = tuple(rows)
        seen = set()
        for row in rows:
            if (type(row) is not dict or type(row[self.key]) is not str or not row[self.key]
                    or type(row[self.group]) is not str or not row[self.group]
                    or row[self.key] in seen or row.get("eligible", True) is not True):
                raise ValueError("invalid or duplicated choice")
            seen.add(row[self.key])
            if self.check(row) is False:
                raise ValueError("eligibility check failed")
        return list(rows) if rank is None else sorted(rows, key=rank)


@dataclass(frozen=True, slots=True)
class SubjectReview(_Composite):
    """Ordered repeatable desk over a list of settled groups in a native dict slot."""
    eligible: Eligible
    validate: Callable
    gate: str
    label: str
    timeout: int
    revision: str
    roster: str = "items"
    choices: str = "options"
    accepted: str = "accepted"
    declined: str = "rejected"
    review: str = "review"
    accept: str = "accept"
    decline: str = "decline"

    def __post_init__(self):
        names = (self.roster, self.accepted, self.declined)
        if (len(set(names)) != len(names) or any(type(k) is not str or not k for k in names)
                or not isinstance(self.eligible, Eligible) or not callable(self.validate)):
            raise ValueError("a checked roster with distinct decision slots is required")

    @classmethod
    def from_offers(cls, eligible, validate, gate, label, timeout, revision, *, projection=None, **slots):
        """Fresh-only ingress. For trusted pre-existing rosters use the low-level constructor."""
        return _Offers(cls(eligible, validate, gate, label, timeout, revision, **slots),projection)

    def _rows(self, v):
        return (row for item in v[self.roster] for row in item[self.choices])

    def _subject(self, v):
        return next((row for row in self._rows(v) if row[self.eligible.key] not in v[self.declined]
                     and row[self.eligible.group] not in v[self.accepted]), None)

    def _has(self, ctx):
        return self._subject(ctx.value) is not None

    def _verify(self, v):
        if self.validate(v) is False:
            raise ValueError("roster refused")
        rows = self.eligible.ordered(self._rows(v))
        roster = {row[self.eligible.key]:row[self.eligible.group] for row in rows}
        accepted, declined = v[self.accepted], v[self.declined]
        if (type(accepted) is not dict or type(declined) is not list or len(set(declined)) != len(declined)
                or set(declined)-roster.keys() or set(declined).intersection(accepted.values())
                or any(k not in roster or roster[k] != group for group,k in accepted.items())):
            raise ValueError("inconsistent roster")
        return v

    def _accept(self, v):
        row = self._subject(v)
        self.eligible.ordered([row])
        accepted = {**v[self.accepted], row[self.eligible.group]:row[self.eligible.key]}
        return {**v, self.accepted:accepted}

    def _decline(self, v):
        key = self._subject(v)[self.eligible.key]
        return {**v, self.declined:[*v[self.declined], key]}

    def compose(self):
        revision = fingerprint((self.revision, self.eligible.key, self.eligible.group, self.roster,
                                self.choices, self.accepted, self.declined, self.validate, self.eligible.check))
        scope = Scope(dict, revision, self._subject, self.timeout)
        gate = scope.gate(self.gate, self.label)
        path = ConsentPath(gate, scope.step(self.accept, self._accept),
                          rejected=scope.step(self.decline, self._decline))
        return (Graph().add(scope.step(self.review, self._verify)).add(path)
                .link(self.review, self.gate, when=scope.guard(self._has))
                .link(self.accept, self.review).link(self.decline, self.review)
                .fragment({"next": (self.review,"succeeded")}))


@dataclass(frozen=True, slots=True)
class Batch(_Composite):
    """Materialize a native serial plan with an explicit order and Return boundary."""
    worker: Fragment | Cell | Refinement
    keys: tuple[str, ...]
    scope: tuple[str, ...]
    criterion: rw.Criterion
    settle: Callable
    name: str = "queue"
    plan: tuple[str,str] = ("batch","1")
    returned: str = "settle"

    @classmethod
    def serial(cls, keys, *, worker, scope, criterion, settle, **options):
        if type(keys) not in (list, tuple) or type(scope) not in (list, tuple):
            raise TypeError("require explicit ordered keys and scope")
        return cls(worker, tuple(keys), tuple(scope), criterion, settle, **options)

    def compose(self):
        if (not self.keys or type(self.keys) is not tuple or type(self.scope) is not tuple
                or len(set(self.keys)) != len(self.keys) or type(self.plan) is not tuple or len(self.plan)!=2):
            raise ValueError("explicit nonempty immutable schedule required")
        worker = _part(self.worker)
        route = worker.entry
        _next(worker)
        tasks = tuple(rw.Task(k, route=route, scope=self.scope, criteria=(self.criterion,),
                              prerequisites=self.keys[max(0, i-1):i]) for i,k in enumerate(self.keys))
        plan = rw.Plan(*self.plan, tasks, required=self.keys)
        return WorkQueue(self.name, plan, {route:worker}, scope=self.scope, selection_grant=len(tasks),
                         settle=self.settle, landing="return", return_name=self.returned)

    @staticmethod
    def judgment(result, *, criterion, key, reason, invalid):
        ref = result.evidence
        if not ref or key != result.order.task.id or not reason:
            return rw.Disposition("blocked", invalid)
        judgment = rw.Judgment(criterion, True, ref.value_id, ref.settlement_id, reason)
        return rw.Disposition("accepted", reason, ref, (judgment,))

    @staticmethod
    def child(route, product, *, start, integrate, state, **options):
        return Child(route, product, order_input_map=start, output_map=integrate,
                     mapped_type=state, options=options)

@dataclass(frozen=True, slots=True)
class Assembly(_Composite):
    """An ordered declaration of named systems. Roles never rename native sites.

    Use explicit place() for a second occurrence with shared literal claims.
    Named Batch routes must stay local. Expose an actual Child to nest them.
    """
    state: Any
    roles: tuple[tuple[str, Fragment | _Composite], ...]

    @classmethod
    def sequence(cls, state, **roles):
        return cls(state, tuple(roles.items()))

    @property
    def parts(self):
        return self.roles

    def __post_init__(self):
        if self.state is None or type(self.roles) is not tuple or not self.roles:
            raise ValueError("explicit carrier and ordered roles required")
        if any(type(item) is not tuple or len(item)!=2 or type(item[0]) is not str or not item[0].strip()
               for item in self.roles) or len(dict(self.roles)) != len(self.roles):
            raise ValueError("expected unique role and declaration pairs")

    def compose(self):
        steps = []
        for role, item in self.roles:
            if isinstance(item, Batch):
                worker = _part(item.worker)
                part = replace(item, worker=worker).compose()
                if (dict(part.exits) != {"next": (part.entry,"complete")}
                        or _port(next(n for n in part.nodes if n.name == _next(worker)))[1] != self.state):
                    raise ValueError("use explicit native wiring for a different scheduled landing")
            else:
                part = _typed(_part(item), self.state)
            steps.append(part)
        return Pipeline(*steps)

    def blueprint(self, name):
        return Blueprint(name, self.compose(), input_type=self.state, output_type=self.state)


@dataclass(frozen=True, slots=True)
class _Offers:
    """Integrate new offers once, before control enters the existing Gate loop.

    This adapter has no start/resume method. A fresh proposal can neither
    provide decision fields nor supply data on native re-entry to the loop.
    """
    desk: SubjectReview
    projection: Any = None

    def __post_init__(self):
        d = self.desk
        if self.projection is not None:
            from .trial import Projection
            if (not isinstance(self.projection,Projection) or self.projection.writes
                    or self.projection.reads!=(d.roster,)):
                raise ValueError("fresh offers require a read-only single roster contract")
        if len(set((d.roster,d.choices,d.accepted,d.declined,d.eligible.group,d.eligible.key))) != 6:
            raise ValueError("distinct offer and reserved decision names required")

    def _validate(self, items):
        d = self.desk
        group, key = d.eligible.group, d.eligible.key
        if type(items) is not list:
            raise ValueError("ordered offer groups required")
        groups, keys = [], set()
        for item in items:
            if (type(item) is not dict or d.accepted in item or d.declined in item
                    or type(item.get(d.choices)) is not list):
                raise ValueError("expected offer group without decisions")
            name = item.get(group)
            if type(name) is not str or not name.strip() or name in groups:
                raise ValueError("invalid or duplicate group")
            groups.append(name)
            for row in item[d.choices]:
                if (type(row) is not dict or d.accepted in row or d.declined in row
                        or type(row.get(group)) is not str or row[group] != name
                        or type(row.get(key)) is not str or not row[key].strip()
                        or row[key] in keys or row.get("eligible",True) is not True):
                    raise ValueError("invalid, duplicate, or wrong-group offer")
                keys.add(row[key])
        return tuple(groups)

    def ingest(self, before, offers):
        """Output map on a single fresh entry site, never a general-purpose reset."""
        d = self.desk
        if (type(offers) is not dict or set(offers) != {d.roster}
                or isinstance(before,dict) and {d.roster,d.accepted,d.declined}.intersection(before)):
            raise ValueError("fresh offers only, no prior roster or decision fields")
        if self.projection is not None:
            self.projection.decode(offers)
        self._validate(offers[d.roster])
        return {d.roster:offers[d.roster],d.accepted:{},d.declined:[]}

    def after(self, producer):
        """Install the ingress on a literal offer-producing site, without a new admission."""
        source = _part(producer)
        if len(source.nodes)!=1 or _next(source)!=source.entry or source.links or source.terminals:
            raise ValueError("one fresh producer required")
        node, = source.nodes
        if (type(node.action) not in (rw.Function,rw.Agent) or node.action.output_type is not dict
                or "output_map" in node.metadata or "mapped_type" in node.metadata):
            raise ValueError("one unmapped dict producer required")
        mapping = pin(self.ingest, revision="offer-1",config={"ingress":fingerprint(self)})
        data = MappingProxyType(dict(node.metadata,output_map=mapping,mapped_type=dict))
        return Pipeline(replace(source,nodes=(replace(node,metadata=data),)),self.desk.compose())

    def serial(self, keys, *, route, product, start, scope, criterion, settle=None, statuses=None, **options):
        """One group per real child. All appends precede the first review.

        The initial envelope is the exact empty compatible roster. Earlier
        groups are retained from the native parent, never supplied by a child.
        Committed votes cannot enter this pre-review-only route.
        """
        if type(keys) not in (tuple,list):
            raise TypeError("ordered task keys required")
        ordered, d = tuple(keys), self.desk
        config = {"ingress":fingerprint(self), "order":ordered, "start":fingerprint(start)}

        if (settle is None)==(statuses is None):
            raise ValueError("choose explicit dispositions or a custom settlement")
        if statuses is not None:
            if (type(statuses) is not tuple or not statuses
                    or any(type(s) is not str or not s.strip() for s in statuses)
                    or len(set(statuses))!=len(statuses)):
                raise ValueError("provide distinct attributable status names")
            def attribute(result):
                item=result.value[d.roster][-1]
                status=item.get("status")
                reason=status if type(status) is str and status in statuses else None
                return Batch.judgment(result,criterion=criterion,key=item[d.eligible.group],
                                      reason=reason,invalid="no attributable production outcome")
            settle=pin(attribute,revision="attributed-1",config=dict(
                statuses=statuses,criterion=criterion,group=d.eligible.group,roster=d.roster))

        def prefix(value):
            if (type(value) is not dict or set(value)!={d.roster,d.accepted,d.declined}
                    or type(value[d.accepted]) is not dict or type(value[d.declined]) is not list
                    or value[d.accepted] or value[d.declined]):
                raise ValueError("expected undecided parent")
            groups = self._validate(value[d.roster])
            if len(groups)>=len(ordered) or groups!=ordered[:len(groups)]:
                raise ValueError("unexpected prior offers")
            return ordered[len(groups)]

        def begin(previous, order, resolve):
            if prefix(previous) != order.task.id:
                raise ValueError("out-of-order child")
            return start(previous,order,resolve)

        def integrate(previous, item):
            if self.projection is not None:
                self.projection.decode({d.roster:[item]})
            if self._validate([item]) != (prefix(previous),):
                raise ValueError("unexpected child group")
            return {**previous,d.roster:[*previous[d.roster],item]}

        worker = Batch.child(route, product, state=dict,
                             start=pin(begin,revision="offer-1",config=config),
                             integrate=pin(integrate,revision="offer-1",config=config), **options)
        production = Batch.serial(ordered,worker=worker,scope=scope,criterion=criterion,settle=settle)
        return Assembly.sequence(dict,production=production,review=d)

    def history(self, snapshot):
        """Correlate committed choices in one quiescent native payload.

        Use only a verified, original family_history snapshot of this product
        with unprefixed site names. This is a consistency check, not evidence
        authentication. Neither display data nor a submitted vote is a grant.
        """
        from ..infra.material import digest,plain
        d=self.desk
        state=snapshot["value"]["envelope"]["payload"]
        self._validate(state[d.roster])
        prior={d.roster:state[d.roster],d.accepted:{},d.declined:[]}
        settled={r["operation_id"]:r["status"] for r in snapshot["settlements"]}
        sites, seen, rows = {}, set(), []
        gate = response = action = None
        reviewed=False
        for index,event in enumerate(snapshot["events"],1):
            if event["sequence"]!=index or event["run_id"]!=snapshot["run_id"]:
                raise ValueError("unrelated or incomplete events")
            op,kind,data=event["operation_id"],event["kind"],event["data"]
            if kind=="turn.admitted":
                if op in sites:
                    raise ValueError("repeated admission")
                sites[op]=data["node"]
                if data["node"] in (d.accept,d.decline) and data["node"]!=action:
                    raise ValueError("decision update without consent")
            site=sites.get(op)
            if kind=="approval.requested" and site==d.gate:
                subject=d._subject(prior)
                if (not reviewed or gate is not None or data["request_id"] in seen or subject is None
                        or data["purpose"]!="procedural" or data["required_by"]!=d.label):
                    raise ValueError("unattributed request")
                seen.add(data["request_id"])
                gate=op,data["request_id"],subject
            if kind in ("approval.decided","approval.consumed") and site==d.gate:
                if gate is None or gate[:2]!=(op,data["request_id"]) or action is not None:
                    raise ValueError("wrong approval occurrence")
                if kind=="approval.decided":
                    if (response is not None or type(data["approved"]) is not bool
                            or data["source"] not in ("manual","automatic")):
                        raise ValueError("inconsistent decision")
                    response=data
                elif data["disposition"] in ("approved","rejected"):
                    if (not response or data["source"]!=response["source"]
                            or response["approved"]!=(data["disposition"]=="approved")):
                        raise ValueError("no matching vote")
                    action=d.accept if response["approved"] else d.decline
                else:
                    gate=response=None
            if (kind!="operation.settled" or site not in (d.review,d.accept,d.decline)
                    or data["status"]!="succeeded"):
                continue
            if settled.get(op)!="succeeded":
                raise ValueError("missing settlement")
            if site!=d.review:
                if action!=site or not gate:
                    raise ValueError("unattributed decision write")
                group,key=gate[2][d.eligible.group],gate[2][d.eligible.key]
                if site==d.accept:
                    prior[d.accepted][group]=key
                else:
                    prior[d.declined].append(key)
                rows.append(dict(request=gate[1],operation=gate[0],group=group,key=key,
                                 approved=response["approved"],source=response["source"],update=op))
                gate=response=action=None
                reviewed=False
            else:
                reviewed=True
            output=[v for v in snapshot["values"] if v["producer_operation_id"]==op]
            if (len(output)!=1 or output[0]["producer_kind"]!="function"
                    or output[0]["content_digest"]!=digest(plain(prior))):
                raise ValueError("different committed roster")
        if plain(prior)!=plain(state):
            raise ValueError("decision fields without native provenance")
        return rows
