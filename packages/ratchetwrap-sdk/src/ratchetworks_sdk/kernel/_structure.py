"""Read-only declaration inspection and immutable, contract-bound substitution.

Structural terms are declared by trusted authors. This module never grants,
executes or resumes work. Raw workflow definitions remain opaque.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Protocol, Any

import ratchetworks as rw

from .build import Blueprint, Built, _describe
from .graph import Fragment, _literal
from .identity import encode, fingerprint
from .registered import Registered
from ._placement import physical, origin, validate_scope


class _Adapter:
    """Inspection-only adapter for a raw constituent without structural methods."""
    value: Any


class Structural(Protocol):
    """Optional workflow protocol. Authors own the purity of their four methods.

    __boundary__ is an immutable declaration of non-child terms, including
    input, output, codec and all roles which control authority and routing.
    A replacement must retain those terms and its actual lowered contract.
    Optional __structure_implementation__() supplies a public revision for
    implementations that cannot be reconstructed from constituent terms.
    """
    def __parts__(self) -> tuple[tuple[str | int, object], ...]: ...
    def __replace_part__(self, name: str | int, new: object) -> Structural: ...
    def __boundary__(self) -> Any: ...
    def compose(self) -> Fragment: ...


def compatible_fragment(old, new, *, composed=False):
    """Original indexed and named leaf contract; no wider substitution here."""
    if (old.entry != new.entry or tuple(old.exits.items()) != tuple(new.exits.items())
            or old.links != new.links or old.terminals != new.terminals
            or len(old.nodes) != len(new.nodes)):
        raise ValueError("placement, topology, guards or exits changed")
    for a, b in zip(old.nodes, new.nodes):
        if a is b:
            continue
        if (replace(a, action=b.action, revision=b.revision) != b
                or fingerprint(a.metadata) != fingerprint(b.metadata)):
            raise ValueError(f"changed ports, binding or authority at {a.name}")
        if a.action is b.action:
            continue
        # A recomposed batch rebuilds both zero-executor controls. They must
        # keep every native term and the actual callback objects unchanged.
        if composed and a.revision == b.revision and type(a.action) is type(b.action):
            if type(a.action) is rw.Return:
                continue
            if (type(a.action) is rw.Schedule
                    and all(getattr(a.action, name) is getattr(b.action, name)
                            for name in ("selector", "settle", "facts", "completion"))
                    and a.action == b.action and fingerprint(a.action) == fingerprint(b.action)):
                continue
        if (a.omitted == "native-unknown" or type(a.action) is not rw.Function
                or type(b.action) is not rw.Function
                or replace(a.action, fn=b.action.fn) != b.action
                or a.revision == b.revision):
            raise ValueError(f"need a revised, contract-equivalent Function at {a.name}")


def _segment(k):
    return (type(k) is str and bool(k.strip())) or (type(k) is int and k >= 0)


def _path(parts):
    if type(parts) is not tuple or not all(map(_segment, parts)):
        raise TypeError("expected a tuple of literal names and non-negative indices")
    return parts


def _family(x):
    if isinstance(x, (Blueprint, Built, Registered, rw.Workflow, rw.Resolved, rw.Function,
                      rw.Schedule, rw.Gate, rw.Agent, rw.ParallelGroup, rw.Subworkflow,
                      rw.Region, rw.GraphSpec, rw.RetireSession, rw.Return)):
        return "product"
    if type(x) is Fragment:
        return "workflow"
    role = getattr(x, "__structure_family__", "workflow")
    if role not in ("check", "worker", "operation", "partial", "workflow"):
        raise TypeError("unsupported structural family")
    hooks = ("__parts__", "__replace_part__", "__boundary__")
    for hook in hooks + (("compose",) if role == "workflow" else ()):
        if not callable(getattr(x, hook, None)):
            raise TypeError(f"{type(x).__name__} needs {hook}() to declare structure")
    return role


def _parts(x):
    if _family(x) == "product" or type(x) is Fragment:
        return ()
    parts = x.__parts__()
    if (type(parts) is not tuple
            or not all(type(p) is tuple and len(p)==2 and _segment(p[0]) for p in parts)
            or len({k for k,_ in parts}) != len(parts)):
        raise TypeError("expected ordered, distinct (name or index, definition) pairs")
    return parts


def _visit(x, path=(), stack=()):
    if id(x) in stack:
        raise ValueError(f"{path!r}: recursive declaration")
    yield path, x
    for role, child in _parts(x):
        yield from _visit(child, (*path,role), (*stack,id(x)))


def _lower(x):
    if type(x) is Fragment:
        return x
    if _family(x) != "workflow":
        raise TypeError("only a complete workflow declaration has a Fragment lowering")
    f = x.compose()
    if type(f) is not Fragment:
        raise TypeError("compose() must return an actual Fragment")
    return f


def _boundary(x):
    return x.__boundary__() if type(x) is not Fragment and _family(x) != 'product' else ()


def _fragment(f):
    """Project the real lowering. Preserve ordered edges and literal scope facts."""
    validate_scope(f.nodes)
    nodes = []
    for n in f.nodes:
        fact = _describe(n, n.child.durable if n.child else False)
        site = physical(n)
        if site:
            ws = site.workspace
            fact['workspace'] = dict(placement=ws.placement, claim=ws.claim,
                                     declaration=ws.declaration, root=str(ws.root))
        guard = origin(n)
        if guard is not None:
            op = guard.site.operation
            fact["operation"] = dict(root=str(op.root), claim=op.claim, mode=guard.site.mode,
                                     ticket=dict(guard.request)["ticket"], profile=op.profile)
        nodes.append(fact)
    return dict(entry=f.entry, nodes=nodes, exits=tuple(f.exits.items()),
                links=tuple((e.source,e.target,e.on,encode(e.when),e.callback_recovery) for e in f.links),
                terminals=tuple((name,outcome.value) for name,outcome in f.terminals))


def _declared(x, path=()):
    children = tuple(_declared(child, (*path,k)) for k,child in _parts(x))
    family = _family(x)
    term = encode(_boundary(x))
    implementation = getattr(x, "__structure_implementation__", None)
    if type(x) is Fragment:
        detail = _fragment(x)
    elif isinstance(x, Built):
        detail = x.describe()
    elif isinstance(x, Blueprint):
        detail = {"name": x.name, "revision": x.revision,
                  "fragment": _fragment(x.fragment) if x.fragment else None,
                  "options": encode(x.options), "available": encode(x.available),
                  "opaque": x.raw is not None}
    elif isinstance(x, Registered):
        detail = dict(product=x.product, symbols=x.symbols, guards=x.guards, spec=x.spec.payload)
    elif family=="product":
        detail = {"opaque": True}
    else:
        detail = encode(implementation() if implementation is not None else None)
    name = type(x).__module__ + "." + type(x).__qualname__
    definition = (None if family=="product" and not isinstance(x,Built) else
                  x.identity if isinstance(x,Built) else
                  fingerprint((name,family,term,detail,tuple((c["path"][-1],c["definition"]) for c in children))))
    return dict(path=path, role=name, family=family, boundary=term, definition=definition,
                declared=detail, parts=children)


def _walk(record):
    yield record
    for child in record["parts"]:
        yield from _walk(child)


def _site_map(record, fragment):
    """An ambiguous or synthesized slot does not acquire a fabricated role."""
    owners = {}
    for item in _walk(record):
        if item["family"]=="workflow" and type(item["declared"]) is dict:
            for n in item["declared"]["nodes"]:
                owners.setdefault(n["name"],[]).append((item["path"], n))
    def sites(mapping, parent=()):
        for node in mapping["nodes"]:
            candidates = [p for p,decl in owners.get(node["name"],()) if decl==node] if not parent else []
            occurrence = (*parent,*node["path"])
            child = node.get("child")
            yield dict(site=node["name"], occurrence=occurrence, parent=parent,
                       authored=candidates[0] if len(candidates)==1 else None,
                       charges=node["charges"], effects=node["effects"],
                       consent=node["consent"], child=child["identity"] if child else None)
            if child:
                yield from sites(child, occurrence)
    return tuple(sites(fragment))


def _match(old, new, path):
    if old is new:
        return
    if type(old) is not type(new) or _family(old) != _family(new):
        raise ValueError(f"{path!r}: changed declaration family or role")
    if _family(old)=="product":
        raise ValueError(f"{path!r}: build or register a new product explicitly")
    a,b = _parts(old),_parts(new)
    if tuple(k for k,_ in a)!=tuple(k for k,_ in b):
        raise ValueError(f"{path!r}: moved, added or removed a role")
    left,right=_boundary(old),_boundary(new)
    if left!=right or encode(left)!=encode(right):
        raise ValueError(f"{path!r}: changed role, binding, port, guard, authority or policy")
    for (k,c),(_,d) in zip(a,b,strict=True):
        _match(c,d,(*path,k))
    if _family(old)=='check' and not a and old.version==new.version and old.predicate is not new.predicate:
        raise ValueError(f"{path!r}: new check implementation requires a new version")
    if type(old) is Fragment:
        try:
            compatible_fragment(old,new)
        except ValueError as e:
            a,b = _fragment(old),_fragment(new)
            terms = [k for k in a if a[k]!=b[k] and k!="nodes"]
            for left,right in zip(a["nodes"],b["nodes"]):
                terms.extend(f"{left['name']}.{k}" for k in left.keys() | right.keys()
                             if left.get(k)!=right.get(k))
            raise ValueError(f"{path!r}: {e}, differing terms {sorted(terms)}") from e


def _updated(old, path, new):
    if not path:
        return new
    head,*rest = path
    children = dict(_parts(old))
    sub = _updated(children[head], tuple(rest), new)
    updated = old.__replace_part__(head, sub)
    expected = {**children, head:sub}
    got = dict(_parts(updated))
    def same(a, b):
        # Editions adapts callable / collection terms afresh on each walk.
        # Compare their underlying siblings by identity, never Python equality.
        if a is b:
            return True
        return type(a) is type(b) and isinstance(a, _Adapter) and a.value is b.value
    if tuple(got)!=tuple(expected) or any(not same(got[k], v) for k,v in expected.items()):
        raise ValueError(f"{path!r}: reconstruction changed a sibling or lost a substitution")
    return updated


@dataclass(frozen=True, slots=True)
class _View:
    value: object

    @property
    def parts(self):
        return _parts(self.value)

    def at(self, path=()):
        x = self.value
        for name in _path(path):
            try:
                x = dict(_parts(x))[name]
            except KeyError:
                raise ValueError(f"{path!r}: unknown constituent {name!r}") from None
        return x

    def lower(self):
        """Use the definition’s ordinary public Fragment escape."""
        return _lower(self.value)

    def describe(self):
        """New detached terms on each call. A display digest is never a review."""
        result = _declared(self.value)
        if result['family']=="workflow":
            fragment = (_fragment(_lower(self.value)) if type(self.value) is not Fragment
                        else result['declared'])
            result.update(expansion=fragment, sites=_site_map(result, fragment))
        elif result["family"] == "operation":
            # This describes a reusable resource, never an issued attempt.
            result["resource"] = self.value.inspect()
        elif isinstance(self.value, Built):
            result["sites"] = _site_map(result,result["declared"])
        elif isinstance(self.value, Blueprint) and self.value.fragment is not None:
            result["sites"] = _site_map(result,result["declared"]["fragment"])
        result["unknown"] = ("live occurrence", "admission", "budget", "material", "effect",
                             "release", "authorization", "decision")
        return result

    def replace(self, path, substitute):
        old = self.at(path)
        if old is substitute:
            return self.value
        structure(substitute)
        _match(old, substitute, path)
        try:
            new = _updated(self.value, path, substitute)
        except (ValueError, TypeError) as e:
            raise ValueError(f"{path!r}: {e}") from e
        structure(new)
        _match(self.value, new, ())
        if _family(new)=="workflow":
            try:
                before,after=_lower(self.value),_lower(new)
                compatible_fragment(before,after, composed=type(self.value) is not Fragment)
                validate_scope(after.nodes)
            except (TypeError,ValueError) as e:
                raise ValueError(f"{path!r}: incompatible lowering: {e}") from e
            native_changed = _fragment(before) != _fragment(after)
            declaration_changed = _declared(new) != _declared(self.value)
            if declaration_changed and not native_changed:
                raise ValueError(f"{path!r}: change is absent from actual native lowering")
            if native_changed and not declaration_changed:
                raise ValueError(f"{path!r}: native change needs a declared implementation revision")
        return new

    def consequences(self, path, substitute):
        """Show affected declaration paths, siblings and site contracts without invoking code."""
        old = self.describe()
        new = structure(self.replace(path, substitute)).describe()
        changes, stable = [], []
        for a,b in zip(_walk(old),_walk(new),strict=True):
            if a["definition"]==b["definition"]:
                stable.append(a["path"])
            else:
                changes.append(dict(path=a["path"],before=a["definition"],after=b["definition"]))
        native=[]
        if 'expansion' in old:
            for a,b in zip(old["expansion"]["nodes"],new["expansion"]["nodes"],strict=True):
                if a!=b:
                    native.append(dict(site=a["name"],before=a,after=b))
        # A declaration digest cannot prove that implementation code is the same.
        affected = {tuple(row["before"]["path"]) for row in native}
        return dict(changed=changes, stable=stable, native=native,
                    bindings="review again" if changes else "unchanged",
                    resources=tuple(row for row in old.get("sites",()) if row["occurrence"] in affected),
                    prior_resource=old.get("resource"), proposed_resource=new.get("resource"),
                    evidence="check applicability" if changes else "no credit inferred",
                    authority=None, unknown=old['unknown'])

    def place(self, prefix, *, parent=()):
        """Specialize a workflow once for an explicitly declared native parent path."""
        if type(parent) is not tuple:
            raise TypeError("expected a parent path")
        for role in parent:
            _literal(role)
        if type(self.value) is Fragment and any(physical(node) for node in self.value.nodes):
            raise ValueError("specialize a reusable physical system before lowering it to Fragment")
        result = _lower(self.value)._place(_literal(prefix), parent=parent)
        validate_scope(result.nodes)
        return result


def structure(definition):
    """Adapt a reusable definition, keeping its family and legacy addressing intact."""
    for _ in _visit(definition):
        pass
    return _View(definition)
