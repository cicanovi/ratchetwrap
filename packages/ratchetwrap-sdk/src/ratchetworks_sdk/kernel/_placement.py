"""Static attachment checks. No file access, grant, work or dispatch."""
from dataclasses import dataclass, replace

from .graph import _name


@dataclass(frozen=True, slots=True)
class _Placed:
    workspace: object
    path: tuple
    parent: tuple


@dataclass(frozen=True, slots=True)
class _Physical:
    """Reconstruct only an explicitly declared SDK physical callback pair."""
    scope: object
    name: str
    worker: object
    workspace: object
    options: tuple
    path: tuple
    parent: tuple
    declaration: object

    @staticmethod
    def shape(node):
        # Do not let relocation rebuild a stale optional policy or dropped charge.
        return replace(node, metadata=tuple(node.metadata.items()))

    def relocate(self, node, path, parent):
        if len(self.path) > 1:
            raise ValueError(f"{node.path} is already placed, use the reusable definition")
        if self.parent and parent != self.parent:
            raise ValueError(f"{node.path} workspace requires the declared enclosing child path")
        # The last role is the actual native name used by Attempts.inspect. Preserve
        # all explicit prefix terms and never derive an exclusion key from this name.
        target = replace(self.workspace, placement=(*parent, *path, _name(path)))
        part = self.scope.physical(self.name, self.worker, workspace=_Placed(target, path, parent),
                                   **dict(self.options))
        return part.nodes[0]


def physical(node):
    """Check both halves of a lowered site; stripping one does not turn it into a new site."""
    prepare = node.metadata.get('input_map')
    invoke = getattr(node.action, 'fn', None)
    plan = getattr(prepare, '_rw_occurrence', None)
    actual = getattr(invoke, '_rw_occurrence', None)
    if plan is None and actual is None:
        return None
    if (plan is not actual or type(plan) is not _Physical or node.path != plan.path
            or plan.workspace.placement[-1] != node.name or plan.shape(node) != plan.declaration):
        raise ValueError(f"{node.path} does not match its physical occurrence")
    return plan


def origin(node):
    owner = getattr(node.metadata.get("input_map"), "__self__", None)
    if owner is not None and type(owner).__module__ == "ratchetworks_sdk.bridge":
        from ..bridge import _AtOrigin
        if type(owner) is _AtOrigin:
            return owner


def validate_scope(nodes, parent=()):
    """Compare within one visible hierarchy, never promise exclusion across roots."""
    claims, occurrences, issued = {}, set(), set()

    def scope(claim, domain):
        if claims.setdefault(claim, domain) != domain:
            raise ValueError("shared claim needs one workspace root and custody mechanism")

    def visit(children, ancestors):
        for node in children:
            plan = physical(node)
            if plan is not None:
                if ancestors and plan.parent[-len(ancestors):] != ancestors:
                    raise ValueError(f"{ancestors + node.path} requires a matching physical child placement")
                space = plan.workspace
                scope(space.claim, ("workspace", space.root))
                key = (space.root, space.placement)
                if key in occurrences:
                    raise ValueError(f"{node.path} ambiguous workspace occurrence")
                occurrences.add(key)
            guard = origin(node)
            if guard is not None:
                op = guard.site.operation
                scope(op.claim, ("operation", op.root))
                ticket = (op.root, dict(guard.request)["ticket"])
                if ticket in issued:
                    raise ValueError(f"{ancestors + node.path} requires a distinct issued attempt")
                issued.add(ticket)
            if node.child is not None and node.child.source.fragment is not None:
                visit(node.child.source.fragment.nodes, (*ancestors, *node.path))
    visit(nodes, parent)
