"""Inspectable, persistent serial composition. No runtime state or new lowering."""
from __future__ import annotations

from dataclasses import dataclass, replace

import ratchetworks as rw

from ..kernel import Fragment, Pipeline, fingerprint
from ..kernel._structure import compatible_fragment as _compatible

__all__ = ["Sequence"]


def _part(value):
    if isinstance(value, (Fragment, Sequence)):
        return value
    if not callable(getattr(value, "compose", None)):
        raise TypeError("expected Fragment or Extension")
    result = value.compose()  # freeze authored declarations, never re-run on inspection
    if not isinstance(result, Fragment):
        raise TypeError("Extension.compose must return a Fragment")
    return result


def _lower(value):
    return value.compose() if isinstance(value, Sequence) else value


@dataclass(frozen=True, slots=True, init=False)
class Sequence:
    """An Extension retaining constituent boundaries through nested pipelines.

    Inspect .parts for the actual declarations. Use replace((i, j, ...), leaf)
    to revise a trusted Function implementation with the same declared terms.
    Review the new binding. No grant or implementation trust is transferred.
    """
    parts: tuple[Fragment | Sequence, ...]

    def __init__(self, *parts):
        object.__setattr__(self, "parts", tuple(map(_part, parts)))
        self.compose()  # fail on malformed assembly now

    def __parts__(self):
        return tuple(enumerate(self.parts))

    def __boundary__(self):
        return ("sequence",)

    def __replace_part__(self, name, new):
        return Sequence(*self.parts[:name], new, *self.parts[name+1:])

    def compose(self) -> Fragment:
        parts = tuple(map(_lower, self.parts))
        for part in parts[:-1]:
            if ("next" not in part.exits or part.exits["next"][1] not in ("succeeded", "approved", "complete")):
                raise ValueError(f"{part.entry} needs explicit next, never infer from an adverse alias")
        return Pipeline(*parts)

    def place(self, prefix: str) -> Fragment:
        return self.compose().place(prefix)

    def describe(self):
        """Indexed paths to actual immutable declarations, not runtime observations."""
        return tuple(((i, *path), part)
                     for i, child in enumerate(self.parts)
                     for path, part in (child.describe() if isinstance(child, Sequence)
                                        else (((), child),)))

    def replace(self, path: tuple[int, ...], substitute) -> Sequence:
        if type(path) is not tuple or not path or type(path[0]) is not int or not 0 <= path[0] < len(self.parts):
            raise ValueError("expected a nonempty, in-range constituent path")
        i = path[0]
        old = self.parts[i]
        if len(path) > 1:
            if not isinstance(old, Sequence):
                raise ValueError("path continues into a leaf")
            new = old.replace(path[1:], substitute)
        else:
            new = _part(substitute)
            _compatible(_lower(old), _lower(new))
        return Sequence(*self.parts[:i], new, *self.parts[i+1:])
