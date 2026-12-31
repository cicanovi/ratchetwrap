"""Selected Editions interfaces. Documentation describes supported usage, with partial typing.

Editions builds declarations for the native runtime. Lowering can return a fragment, a pair of fragments with an
optional probe, or a composable unit. The native runtime controls execution. The easy route stays
``Blueprint(...).build().bind(LocalReview...).run(value)``.
"""
from __future__ import annotations
from argparse import ArgumentParser, Namespace
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from pathlib import Path
from socket import socket
from threading import Event
from types import UnionType
from typing import Any, Generic, Literal, NoReturn, Protocol, Self, TypeAlias, TypeVar

from pydantic import BaseModel
from ratchetworks import Agent, AgentProfile, Budget, Context, Criterion, Disposition, OrderResult, Runtime
from ratchetworks_sdk import (Allowance, Assembly, Blueprint, Cell, Eligible, Fragment, Quota, Refinement, Retain,
                              Revision, Scope, Trial)
from ratchetworks_sdk.components.managed import ManagedRecipe as Recipe, Report, Specialization
from ratchetworks_sdk.infra.exchange import Exchange
from ratchetworks_sdk.infra.material import (Artifacts, Derivatives as Derivatives, Inventory as Inventory,
                                             plain as plain, read as read, write as write)
from ratchetworks_sdk.infra.mounted import (CustodyError as CustodyError, MIB as MIB, MOUNT_CHECK as MOUNT_CHECK, Mounted,
                                            PIN as PIN, Unavailable as Unavailable, WorkerFailed as WorkerFailed)
from ratchetworks_sdk.infra.peer import LocalPeer as LocalPeer, Media as Media, loopback as loopback
from ratchetworks_sdk.infra.records import RecordPlan as RecordPlan, Records
from ratchetworks_frames import Collector

# ------------------------------------------------------------------------------------------------ plain data (L1)
Json: TypeAlias = None | bool | int | float | str | list["Json"] | dict[str, "Json"]
JsonIn: TypeAlias = None | bool | int | float | str | Sequence["JsonIn"] | Mapping[str, "JsonIn"]
StrictRow: TypeAlias = dict[str, Json]
RowIn: TypeAlias = Mapping[str, JsonIn]
Row: TypeAlias = dict[str, Any]                 # Local callback carrier, NOT a validated wire shape.
class OptionalField:
    """An immutable field declaration: absence is allowed; null requires an explicit nullable shape."""
    field: Schema
Schema: TypeAlias = type[int] | type[float] | type[str] | type[bool] | UnionType | tuple[str | None, ...] | list["Schema"] | dict[str, "Schema | OptionalField"]
def optional(field: Schema, /) -> OptionalField: ...
def validate_schema(value: object, schema: Mapping[str, object], /, *, limit: int = 65536) -> None: ...
Files: TypeAlias = dict[str, bytes]             # relative POSIX name -> bytes
Pins: TypeAlias = dict[str, str]                # relative POSIX name -> SHA-256 hex
Keys: TypeAlias = tuple[str | int, ...]         # a path of named parts: a nonblank name or an index
Stop: TypeAlias = Event | None
Rank: TypeAlias = int | float | str | tuple[bool | int | float | str, ...]
Guard: TypeAlias = Callable[[Context], bool]
FrameResult: TypeAlias = tuple[bytes, bytes, str | None, int | None]
Begin: TypeAlias = Callable[[Any, Any, Any], Row]     # native order_input_map: (parent, order, resolve) -> child

# A selector takes no arguments and resolves a callable. Direct and Revised pin the selected perform and inspect
# callables when building the pattern. Each use checks the callable again, including the receiver and function for
# a bound method. A changed target raises RuntimeError. This check applies within the process. Preserve the reviewed
# implementation and deployment revision for durable work. Other selectors resolve at their documented point of use.
T = TypeVar("T")
S = TypeVar("S")

def digest(value: Any) -> str:
    """State identity from ``material.digest(material.plain(value))``. Keys are sorted, JSON is compact,
    non-ASCII characters are preserved and NaN is refused."""
def canonical(value: Any) -> bytes:
    """``json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()``: ASCII-escaped. Bytes of a
    framed recipe. Not interchangeable with ``digest``'s encoding."""
def raw_digest(data: bytes) -> str:
    """SHA-256 hex of the bytes via ``infra.material.digest``."""
def sha(path: str | Path) -> str:
    """SHA-256 of the bytes read by ``supervision.file_digest(Path(path))``. This call follows symbolic links."""
def is_pin(value: object) -> bool:
    """True for a ``str`` of exactly 64 lowercase hex digits. Never raises."""
def is_image(value: object) -> bool:
    """True for a ``str`` that fully matches ``infra.mounted.PIN`` (``sha256:`` and 64 hex digits). Never raises."""
def require(ok: object, issue: str) -> None:
    """``if not ok: raise ValueError(issue)``. The words are always the caller's."""
def expect(row: Row, issue: str, /, **values: object) -> Row:
    """Returns ``row`` when every named field satisfies its value, else refuses ``issue``.
    A value that is a class or function is called on ``row.get(name)`` and must return a true result; any other value must
    equal it and have the same type (``True`` never matches ``1``). A missing field fails. Fields not named are not read."""
def order(plan: Row, required: tuple[str, ...], *, optional: tuple[str, ...] = ()) -> None:
    """Key set only. Refuses ``"expect a, b and c"`` (declared order, one name stands alone) unless ``plan`` is exactly a
    ``dict`` whose keys are ``required`` plus any of ``optional``. ``TypeError`` for repeated or overlapping names."""
def bounds(plan: Row, **caps: int) -> None:
    """In written order, refuses the field's name unless ``type(plan[name]) is int`` and ``0 <= plan[name] <= cap``. The
    caller places this call where the check belongs among its own."""
def closed_schema(**fields: Schema | OptionalField) -> StrictRow:
    """Closed object. Required/optional and nullable independent. Supports finite real numbers, exact bool/int, enum,
    homogeneous array, nested closed objects including empty. Preserve original serialized schema ordering and legacy subset.
    Use the shared SDK and guest validator, with bounded decoding and strict duplicate rejection."""
def read_absolute(path: Path, limit: int = 10_000_000) -> bytes:
    """``infra.material.read(path.absolute(), limit)`` refuses links and enforces the size limit while reading."""
def load_object(path: Path) -> Row:
    """``checks.decode(read_absolute(path, 1_000_000), limit=1_000_000)``: duplicate keys and non-finite numbers refused."""


class Demand:
    """The most a definition can use. A request, never a grant: Core still reserves, debits and refuses (native Budget).

    Turns, dispatches, decisions and named charges are debits. Authored rows use sum for sequence
    and parallel, maximum for alternatives and multiplication for a finite repeat. Capacity adds
    for parallel and otherwise takes a peak. Bytes are a peak, seconds an estimate and bindings
    a union. For graph-derived work check ancillary coverage before treating a subtotal as a bound.

    A derived pricing_v1 in describe() carries fixed and shared named-pool terms and reservation constraints. Combining or
    repeating may reprice earlier work under a larger pool. Preserve zero-valued named keys.
    A failed admission may spend a turn without dispatch. Open demand identifies unproved costs.
    Use an independently reviewed manual budget when automatic derivation is unavailable."""
    turns: int
    dispatches: int
    decisions: int
    named: Mapping[str, int]
    capacity: int
    bytes: int
    seconds: float
    bindings: frozenset[str]
    unknown: tuple[str, ...]
    def __init__(self, turns: int, dispatches: int, named: Mapping[str, int] | None = None, /, *, decisions: int = 0,
                 capacity: int = 1, bytes: int = 0, seconds: float = 0.0, bindings: Iterable[str] = (),
                 **charges: int) -> None:
        """``charges`` are added to ``named``; a charge whose name is one of the words above must use the mapping. Refuses
        the dimension's name for a Boolean, a non-integer count, a negative, a non-finite ``seconds``, ``capacity`` below
        one, an empty name, or a name given twice."""
    @staticmethod
    def open(*reasons: str) -> Demand:
        """An unknown demand, with the reasons it could not be bounded. ``unknown`` is empty for every other demand."""
    def then(self, other: Demand) -> Demand: ...
    def either(self, other: Demand) -> Demand: ...
    def beside(self, other: Demand) -> Demand: ...
    def times(self, n: int | None) -> Demand:
        """``n`` passes. ``None`` (no declared limit) gives ``open("repeat without a limit")``. ``times(0)`` keeps no
        debit and retains applicable named slots."""
    def excess(self, ceilings: Mapping[str, Any]) -> tuple[str, ...]:
        """Every debit/peak/binding that does not fit the separate reviewed demand ceiling mapping,
        in table order: ``"turns"``, ``"named.edits"``, ``"bindings.critic"``. A dimension or charge the ceiling does not
        list has a ceiling of zero; seconds only compared if explicit estimate allowance, not deadline. Unknown demands return ``"unknown: <reason>"`` for each reason. ``()`` means it fits numerically. Check named key availability separately before admission."""
    def budget(self, *, deadline: float | None = None) -> Budget:
        """``rw.Budget(turns, dispatches, named, deadline_seconds=deadline)``. Refuses an unknown demand. The deadline is
        the caller's choice; the derived ``seconds`` is never used for it."""
    def describe(self) -> Row: ...

def demand(definition: object, /, *, scope: Scope | None = None, limits: Mapping[str, int] | None = None) -> Demand:
    """Estimate a lowered graph under the supplied scope and named limits.
    Include exhaustion exits, pre-entry work and child allocation. A retained zero slot
    can still need admission. Cycles without a proved finite horizon, open service
    and unsupported grants may produce unknown. No limit grants execution authority."""


# ------------------------------------------------------------------------------------------------ structure (L2)
class Part:
    """Immutable declaration. The named parts come from the constructor arguments in declaration order.
    Use ``kernel.structure`` to inspect parts and boundary terms. Select a part in a tuple or mapping by its integer
    index or key. For example, use ``("modes", 0)`` for the first tuple element."""
    def describe(self) -> Row:
        """Returns a structural description. Workflow-family values include an expansion. A partial part may need a
        scope and explicit lowering first."""
    def parts(self) -> tuple[tuple[str | int, object], ...]: ...
    def at(self, path: Keys) -> object:
        """The constituent at a path of names. Refuses naming the first name that is missing and the names that exist."""
    def replacing(self, path: Keys, value: object) -> Self:
        """Returns a revised declaration. Rebuild and review it. Structural compatibility checks cannot establish
        equivalent behavior or confer approval.

        The original stays unchanged. The replacement must fill the same role. Constructors run again and can reject
        an invalid combination. For a substitution checked against the declared boundaries, use
        ``structure(x).replace(path, new)``. Neither operation changes a running workflow."""
    def changes(self, other: Self) -> tuple[Row, ...]:
        """One row per path whose definition differs, in declaration order: ``path``, ``before``, ``after`` and ``kind``,
        one of ``implementation``, ``policy``, ``authority`` (charges, bindings, claims, limits, statuses) or ``shape``.
        Any row means the product must be reviewed again. A digest cannot show that two bodies behave the same."""

class Lowerable(Protocol):
    """A scope-lowerable Station or compatible custom declaration, not differently parameterized Series/Direct/Revised."""
    def lower(self, scope: Scope) -> Fragment | Cell | Refinement: ...
    def demand(self, scope: Scope, /, *, limits: Mapping[str, int] | None = None) -> Demand: ...

class Perform(Protocol):
    def __call__(self, state: Row, /, *, stop: Event) -> Row: ...
class Site(Part):
    """One physical step: node name, the named budget it debits, its time limit in seconds, the state key of its result."""
    name: str
    charge: str
    timeout: float
    result_key: str
    def __init__(self, name: str, charge: str, timeout: float, result_key: str) -> None: ...
class ExecutionPlan(Part):
    """Physical work on its own. No file, record, review, tool or container is implied.

    An attempt is ``(private root, definition revision, node path, subject, visit)``. A claim is the name of what must not
    be used twice at once. They are different values with different jobs, and equal claims never make equal attempts."""
    def __init__(self, private: Path, parent: tuple[str, ...], claim: str, subject: str, visit: str, site: Site,
                 perform: Perform, *, refusal: type[Exception] | None = None,
                 decline: Callable[[Row, Exception], Row] | None = None,
                 probe: Site | None = None, check: Perform | None = None) -> None:
        """``subject`` and ``visit`` name state fields. ``probe`` with ``check``, and ``refusal`` with ``decline``, come in
        pairs (``TypeError``). ``refusal`` must be a specific application exception (rules of ``Scope.physical``)."""
    def lower(self, scope: Scope) -> tuple[Fragment | None, Fragment]:
        """For the probe, when declared, and then the work: ``Workspace(private, scope.revision, (*parent, s.name), claim)``
        and ``scope.physical(s.name, f, workspace=..., timeout=s.timeout, charge=s.charge, subject=subject, visit=visit,
        result_key=s.result_key, released_refusal=refusal, decline=decline)`` from ``components.systems.Scope``.
        Preparing issues a ticket and starts nothing. On entry the ticket is recomputed, the claim is fenced, and the
        result is recorded only after the worker has returned. Only ``refusal`` becomes data. Cancellation, a timeout, a
        lost worker and ``CustodyError`` stay native and are never retried or read as "nothing happened"."""


# ------------------------------------------------------------------------------------------------ material and records (L2)
class WorkingSet:
    """A closed set of editable files with one verified origin, over ``infra.material.Inventory``."""
    def __init__(self, inventory: Inventory, base: Path, initial: str, observe: Callable[[Path], str],
                 origin: str) -> None: ...
    def read(self, path: Path) -> Files:
        """``inventory.capture(path, closed=True)``: exact members, no links, stable while read."""
    def identity(self, path: Path) -> str: ...
    def start(self, dest: Path, *, source: Path | None = None) -> str:
        """Refuses ``"unverified baseline"`` unless ``observe(source or base) == origin``; projects the inventory; refuses
        ``"editor baseline drift"`` unless its digest is ``initial``; publishes into a new ``dest`` and returns the
        digest."""
    def copy(self, src: Path, dest: Path, *, expected: str | None = None) -> str:
        """``inventory.copy(src, dest, closed=True, expected=expected)``."""

class Layout(Part):
    """Folder and file names of a record book. ``source`` is (versions, proposals); ``rejection`` is (folder, file)."""
    directory: str
    report: str
    order: str | None
    source: tuple[str, str] | None
    rejection: tuple[str, str] | None
    def __init__(self, directory: str, report: str, order: str | None = None, source: tuple[str, str] | None = None,
                 rejection: tuple[str, str] | None = None) -> None: ...

class Material:
    """Read-only view of one recorded attempt. Opening it verified the record; every read verifies its bytes again."""
    subject: str
    revision: int
    identity: str
    folder: Path
    report: Row
    receipt: Row
    def read(self, name: str, *, limit: int) -> bytes:
        """``Records.require`` in ``infra.records`` checks the file against the pin captured from ``report["files"][name]``."""

class Book(Part):
    """Recorded attempts. A Book wraps an ``infra.records.RecordPlan``. Calls such as ``Book.capture`` delegate to that
    plan. The wrapped plan records attempts independently of any evaluator or score."""
    records: Records
    editable: Inventory
    lower: RecordPlan
    producer: Outputs | None
    @classmethod
    def from_plan(cls, plan: RecordPlan) -> Book:
        """Wrap a plan the application made with ``Records.plan``. ``TypeError`` for anything else. ``editable`` raises
        ``AttributeError`` when the plan has no source inventory. ``producer`` is None; ``Outputs.records`` sets it."""
    def path(self, root: Path, subject: str, revision: int) -> Path: ...
    def destination(self, root: Path, state: Row) -> Path: ...
    def commit(self, root: Path, state: Row, report: Row, provenance: Row, **extra: Any) -> str: ...
    def check(self, root: Path, row: Row, *, read: bool = False, record_only: bool = False) -> Any: ...
    def record_only(self, root: Path, row: Row) -> Row:
        """``check(root, row, record_only=True)``. Source and artifact files are still verified."""
    def view(self, root: Path, row: Row) -> Material:
        """Verify ``row`` as ``record_only`` does and return a read-only view. For checks, reports and packets that need
        neither a producer nor a review."""
    def seed(self, root: Path, state: Row) -> Files: ...
    def contribute(self, root: Path, packet: Row, files: Files, *, editable: bool) -> str | None: ...
    def capture(self, root: Path, state: Row, revision: int) -> str: ...
    def freeze(self, root: Path, state: Row, category: str, details: list[Row], *, provenance: Row | None = None,
               proposal: bool = False, reported: str | None = None) -> Row: ...
    def rejected(self, root: Path, row: Row) -> Row: ...
    def issues(self, root: Path, item: Row) -> Iterator[tuple[Row, Row]]:
        """``for row in item.get("issues", ()): yield row, self.rejected(root, row)``."""
    def inventory(self, verified: list[Row], rejected: list[Row]) -> list[Row]: ...
    def verify_item(self, root: Path, item: Row) -> Any: ...
    def pending(self, root: Path, payload: Row, *, locate: Callable[[str, Row], tuple[int, str | None]]) -> Row | None: ...
    def snapshot(self, folder: Path, subject: str) -> Pins: ...
    def versions(self, source: Path, initial: str) -> Versions:
        """``WorkingSet`` over ``editable`` whose origin check is the producing library's ``digest == origin``. Refuses
        ``"a book without a producer has no origin; use WorkingSet"`` for a Book made by ``from_plan``."""

class Settings(Protocol):
    def __call__(self, profile: str, settings: Row | None = None) -> Row: ...
class Signature(Protocol):
    """Content signature of a library: SHA-256 over the bytes of its members in order, then a label."""
    def __call__(self, root: Path, profile: str, /, *, settings: Row | None = None) -> str: ...
    def over(self, files: Files, root: Path, profile: str, /, *, settings: Row | None = None) -> str:
        """The same signature with ``files`` in place of the members of that name, and the rest read from ``root``. For
        an edited copy whose fixed members must come from the verified library."""
    def recorded(self, root: Path, recipe: Row, /, *, files: Files | None = None) -> str:
        """The signature a recorded job must carry: the label is filled from the recipe's own fields, so nothing has to
        guess which request argument was the profile. ``files`` as in ``over``."""
class Index(Protocol):
    def __call__(self, source: Path | None = None) -> dict[str, Row]: ...
class Library(Part):
    """A pinned folder of inputs: ordered ``names``, optional ``extras`` and the sorted files of one folder.
    ``members`` are what signatures cover (names, then the folder). The inventory also contains ``extras``."""
    def __init__(self, names: tuple[str, ...], *, extras: tuple[str, ...] = (), folder: str | None = None,
                 pattern: str | None = None, count: int | None = None, origin: str | None = None) -> None:
        """``folder`` and ``pattern`` come together. ``origin`` is the digest the whole inventory must have."""
    def members(self, root: Path) -> list[Path]:
        """Refuses ``"symlinked <folder>"``. ``count`` is checked by ``fixed`` and ``index``, not here."""
    def inventory(self, root: Path) -> Inventory: ...
    def digest(self, root: str | Path) -> str:
        """``i = inventory(root); return i.digest(i.project(root))`` using ``infra.material.Inventory``."""
    def fixed(self, root: Path, *, without: tuple[str, ...]) -> Files:
        """Bytes of the inventory except ``without``. Refuses ``"baseline changed"`` unless the count and origin hold."""
    def index(self, root: Path, name: str, key: str, pin: str, *, content: str | None = None, limit: int,
              errors: tuple[str, str, str]) -> Index:
        """A lookup over one JSON list in the library. Each call reads again: ``errors[0]`` when it cannot be opened,
        ``errors[1]`` when its digest is not ``pin``; decoded within ``limit``; keyed by ``row[key]``, repeats refused.
        ``content`` is the digest of the members alone; ``Inspection.sign`` refuses ``errors[2]`` when it or ``count``
        does not hold for the library actually used."""
    def signer(self, settings: Settings, label: str) -> Signature:
        """``label`` is a ``str.format`` template filled from ``settings(profile, settings)``, or by ``recorded`` from a
        recipe. A field that neither has raises ``KeyError``."""

class Worker(Part):
    """One container role: the mount points it may have, memory in GB, processes, at most one private read-only file and at
    most one private socket directory (written as the socket's own path)."""
    def __init__(self, name: str, mounts: tuple[str, ...], gb: int = 4, pids: int = 128, private: str | None = None,
                 socket: str | None = None, *, meter: bool = False) -> None: ...
class Isolation(Mounted):
    """Optional rootless local containers for named roles using ``infra.mounted.Mounted`` and ``MountProfile``."""
    default: str
    def __init__(self, prefix: str, default: str, *, workers: tuple[Worker, ...], runtime_env: str, path: str,
                 env: tuple[str, ...] = (), progress: tuple[str, ...] = (), sample: str = "",
                 notices: tuple[str, ...] = (), binary: str | None = None) -> None:
        """Each worker becomes ``MountProfile((*mounts, private, socket folder), gb, pids, private=..., sockets=..., path,
        environment=env, markers=(*progress, *notices), sample, meter)``. ``progress`` are words the program prints;
        ``notices`` are words that tools staged in a container print, which no direct run can. Without ``binary`` the first
        of ``/usr/bin/podman`` and ``/usr/local/bin/podman`` that exists is looked up at first use, never on import. Never
        pulls or builds."""
    def resolve(self, image: str | None = None) -> str:
        """The pinned id of a local image, ``default`` when omitted. ``Unavailable`` when it cannot be inspected."""
    def select(self, image: str | None, variable: str) -> str:
        """``resolve(image or os.environ.get(variable) or default)``."""
    def broker(self, handler: Callable[[socket], None]) -> Callable[[], AbstractContextManager[Path]]:
        """A function that opens ``infra.guest.scoped_socket(<socket file name>, handler)`` for the one
        worker that declares a socket. The handler decides every destination; the SDK allows none."""
class RunMounted(Protocol):
    def __call__(self, image: str, role: str, argv: list[str], mounts: Mapping[str, Path], /, *, data: bytes = b"",
                 stop: Stop = None, stall: float = ..., limit: int = ..., cwd: str = "/tmp",
                 progress: Callable[[], None] | None = None) -> tuple[bytes, bytes]: ...

class Audit(Protocol):
    def __call__(self, log: bytes, recipe: Row, executable: str | None, capability: Row | None, /) -> Row: ...
class Approve(Protocol):
    """Application policy: return the capability evidence this recipe needs, or raise. Called once before the launch."""
    def __call__(self, recipe: Row, image: str, capability: Row | None, /, *, stop: Stop = None,
                 **executable: str) -> Row | None: ...
class Comparison(Protocol):
    def __call__(self, image: str = ..., *, stop: Stop = None, **executable: str) -> Row: ...
class Method(Part):
    """How one program is asked to do one job. ``build(root, *request, **options) -> recipe`` is the application's; the SDK
    never reads a request argument. ``command(*[recipe[k] for k in positional], script, out, **options)`` returns the
    arguments after the program name."""
    def __init__(self, build: Callable[..., Row], signature: Signature, approve: Approve, command: Callable[..., list[str]],
                 positional: tuple[str, ...], options: Mapping[str, object] | None = None) -> None: ...
class Proof(Part):
    """``observe`` reads the program's log into a report. ``fields`` are the report keys that came from the program itself,
    ``prefix`` starts its one report line and ``require`` refuses in the application's words. With these four the SDK can
    read the evidence again (``Outputs.recheck``) without a second description of the same line."""
    def __init__(self, observe: Audit, fields: tuple[str, ...], prefix: bytes, require: Callable[[bool], None]) -> None: ...
class Fields(Part):
    """The application's names for evidence. ``subject``, ``count`` and ``placement`` are recipe keys; ``executable``,
    ``report`` and ``source`` receipt keys; ``signature`` a manifest key; ``log``, ``manifest`` and ``index`` file names.
    ``log`` is ``<program>.log`` when it is not given."""
    def __init__(self, *, subject: str, count: str, placement: str, executable: str, report: str, source: str,
                 signature: str, log: str | None = None, manifest: str = "manifest.json",
                 index: str | None = "index.html") -> None: ...

class Program(Part):
    """A supervised external program. Without a ``channel`` it returns values or trees and needs no frame protocol."""
    def __init__(self, channel: Collector | None, started: bytes, refusal: type[Exception], *, local: str | None, role: str,
                 stall: Callable[[], float], name: str | None = None, progress: tuple[str, ...] | None = None,
                 sample: str | None = None, isolation: Isolation | None = None,
                 mounted: Callable[[], RunMounted] | None = None) -> None:
        """``local`` names the direct route (a value that is not an image). None means there is no direct route, and one is
        never used instead of a container. ``name`` is the executable, by default the channel's program. ``progress`` and
        ``sample`` are the words by which a live run is recognized, by default those of ``isolation``, because both
        placements run one program. ``stall`` is a watchdog on that progress, not a limit on the length of a run."""
    def launch(self, command: list[str], home: Path, log: Path, stop: Stop, *, pin: str | None = None) -> tuple[str, int]:
        """``supervision.Direct(progress, sample, stall()).launch(command, home, log, stop, started=started, rejected=refusal,
        pin=pin)``. Returns the program's digest and peak memory after the process group is
        gone."""
    def comparison(self, tool: Path, report: Callable[[bytes], Row], *, limit: int, owner: str, arguments: tuple[str, ...],
                   require: Callable[[bool], None], required: tuple[str, str], success: str,
                   refusals: tuple[str, ...]) -> Comparison:
        """Narrow protocol: does the installed program really support one option? The tool runs the option and a control and
        reports ``{owner, required[0], supported, reason, trial, control}``. Each call: 1. ``require`` that the image is
        ``local`` or an image id. 2. ``Facility.value`` runs the pinned tool with the program and arguments,
        using either ``launch`` or ``mounted``. On the direct route the keyword matching the program's name selects an
        alternate executable. 3. ``report(raw)``. 4. ``require``
        in order: on the direct route the measured binary is ``data[owner]["binary"]``; the key set is exact,
        ``data[required[0]] == required[1]``, ``supported`` is a Boolean and ``control`` a digest; when supported, ``reason
        == success`` and ``trial`` is a digest different from ``control``; otherwise ``reason in refusals`` and ``trial`` is
        None. 5. Return the report with ``image`` and ``observer_sha256``. A negative answer is a result, not an error; what
        it means is the caller's."""
    def outputs(self, library: Library, worker: Path, observer: Path | None, method: Method, proof: Proof | None = None, *,
                keys: Fields, preview: str | None = None, optional_empty: tuple[str, ...] = (), mismatch: str,
                members: Callable[[Row], Iterable[str]] | None = None) -> Outputs:
        """``members(recipe)`` lists the files a job writes; by default the channel's names for ``(recipe[subject],
        recipe[count])``. ``TypeError`` when there is neither. ``mismatch`` is the refusal for a wrong signature."""

class Inspection:
    """Independent reading of one delivery. Nothing here came from the producer's own summary. Closed after its block."""
    item: Row
    recipe: Row
    manifest: Row
    observation: Row
    @property
    def signature(self) -> str:
        """The recomputed content signature. For a framed delivery it was already compared when the block opened; for a
        tree it exists only after ``sign``. ``RuntimeError`` before that."""
    def sign(self, error: str) -> str:
        """Tree only. Recompute the library signature from its members now on disk, refuse the index's ``errors[2]`` when
        the content pin or count fails, then refuse ``error`` unless the manifest carries the same value. Returns it."""
    def expect(self, members: Iterable[str]) -> None:
        """Refuses ``"Unexpected worker output inventory"`` unless the delivered files are exactly recipe, log, manifest,
        index (when declared) and ``members``."""
    def complete(self, derived: Files, report: Row) -> Row:
        """``Artifacts.complete(folder, outputs, derived, report, prior=prior)`` writes the
        derived files once, or with ``prior`` compares every byte and writes nothing. Each call checks the original files
        again. A second call is refused."""

class Outputs(Part):
    """What a program delivers and how it is read back. It owns the expected layout and artifact names, so producing needs
    no record book (``Facility(..., artifacts=files)``; the Book is only another way to state the same two facts).
    ``files`` is ``Artifacts((("recipe_sha256", "recipe.json"), ("manifest_sha256", keys.manifest)), preview,
    optional_empty)`` from ``infra.material``."""
    files: Artifacts
    keys: Fields
    def recipe(self, source: Path, /, *request: Any, **options: Any) -> Row:
        """``method.build(source, *request, **options)``."""
    def produce(self, source: Path, out: Path, /, *request: Any, stop: Stop = None, capability: Row | None = None,
                **options: Any) -> Row:
        """One local run into a new folder. Use the program's own name as a keyword to choose the
        executable; every other option goes to the recipe. 1. Resolve and protect both paths (``material.checked``,
        ``destination``). 2. Build the recipe. 3. ``capability = approve(recipe, local, capability, stop=stop,
        <program>=executable)``. 4. ``Facility(library.inventory(base), artifacts=files).tree(...)``
        with the worker and observer pinned to the digests in the recipe, the recipe as
        sorted, two-space-indented JSON and a newline, and ``expected_outputs`` from ``members``. 5. Inside ``inspect``:
        refuse ``mismatch`` unless the manifest carries ``signature.recorded(base, recipe)``;
        return ``{executable: digest, report: observe(log, recipe, digest, capability)}``. Returns the receipt. ``refusal``
        from ``launch`` propagates only after release; nothing is retried."""
    def recheck(self, receipt: Row, recipe: Row) -> Row:
        """Run ``proof.observe`` again on the recorded event instead of trusting the recorded result. 1. ``data =
        receipt[keys.report]``; ``event = {k: data[k] for k in proof.fields}``. 2. ``proof.require`` a digest in
        ``data["launcher_sha256"]``. 3. Rebuild the log as ``proof.prefix + json(event)``, preceded by ``channel.marker +
        launcher + newline`` only when ``receipt[keys.executable]`` is None (the binary was measured inside a container).
        4. ``observe(log, recipe, receipt[keys.executable], data["capability"])``. 5. ``proof.require`` that sorted JSON of
        the result equals that of ``data``. Returns ``data``. ``TypeError`` for outputs declared without a proof."""
    def open(self, out: Path, subject: str, receipt: Row, source: Path, catalog: Index, *,
             error: str) -> AbstractContextManager[Inspection]:
        """1. ``item = catalog(source)[subject]``; 2. ``files.inspect(out, receipt)`` via ``Artifacts.inspect``; 3. load the
        recipe and manifest, 1 MB each. Inside and around the block, ``OSError``, ``AttributeError``, ``TypeError``,
        ``KeyError``, ``IndexError``, ``OverflowError``, ``struct.error``, ``zlib.error`` and ``RecursionError`` become
        ``ValueError(error.format(error=exc))`` from the original. ``ValueError`` and everything else pass unchanged."""
    def records(self, *, group: tuple[str, str], phase: tuple[str, str], tracks: tuple[str, str], layout: Layout,
                editable: int, derivatives: Callable[[str], Derivatives], transform: Callable[..., Any],
                rejected_count: Callable[[str], int]) -> Book:
        """``Records(*group, keys.subject, "revision").plan(...)`` with this object's artifacts,
        ``layout`` names and the library's ``names`` as the source inventory (text, ``editable`` bytes per member, report
        key ``keys.source``, fallback ``library.origin``; its folder and extras are not editable). ``tracks[0]`` selects the
        tree inventory, ``tracks[1]`` the channel; another track refuses ``"unknown production profile"``. The adverse
        snapshot lists recipe, log, ``incomplete.json`` and the members for ``rejected_count(subject)``. ``phase`` is
        (evidence key, value when nothing was produced)."""

class Codes(Part):
    """Codes raised with the program's refusal type by a framed run: exit status 1, undecodable output, unusable report,
    wrong signature. The channel's own status table adds the rest. An unlisted exit status stays ``WorkerFailed``."""
    def __init__(self, incomplete: str, invalid: str, report: str, signature: str) -> None: ...
class Versions(WorkingSet, Part):
    """The editable files of a Book, revision by revision."""
    def framed(self, location: str, *, tools: tuple[str, str] | tuple[str, str, str], recipe: Callable[..., Row],
               omit: tuple[str, ...] = (),
               switch: tuple[str, str] | None = None, catalog: Index, encoder: Callable[[bytes], bytes],
               fixture: Callable[[Files, str], Files] | None = None,
               direct: Callable[[], Callable[..., FrameResult]] | None = None,
               codes: Codes, errors: tuple[str, str, str], source: str = "source") -> Framed:
        """A program whose inputs are one revision and whose files return as bounded frames. ``tools`` are (worker,
        collector) or (worker, collector, observer) beside ``location``. ``recipe(*request, **options)`` builds the
        application's recipe, minus ``omit``. ``switch`` is (recipe key, collector flag). ``fixture`` authorizes the direct
        route and ``direct`` selects it; they come together (``TypeError``), and without them there is no direct route.
        ``errors`` are the refusals for a changed source, a wrong signature and an unreadable delivery."""
class Framed(Part):
    source: str
    tools: dict[str, Path]
    home: Path
    def plan(self, *request: Any, settings: Row | None = None) -> Row:
        """The last two arguments are the expected source digest and the placement; the rest are the recipe's. Refuses
        ``"unpinned " + keys.placement`` (underscores as spaces) unless the placement is the program's ``local`` word or an
        image id. Returns the recipe without ``omit``, plus ``keys.source``, ``keys.placement`` and ``tools`` (name to
        digest, including the frame module)."""
    def stage(self, home: Path, files: Files, plan: Row) -> tuple[Path, Path]:
        """``Facility.stage`` into caller-declared source and native tools with ``library.fixed`` as the overlay."""
    def verify(self, source: Path, tools: Path, plan: Row) -> None:
        """``infra.facility.Facility.verify``."""
    def receive(self, data: bytes, out: Path, subject: str, count: int) -> Pins:
        """Uses ``infra.frames.FrameSet.receive`` to write the manifest re-encoded with ``canonical`` and other members
        through ``encoder``. Returns their digests. A manifest rejected during sanitization is preserved."""
    def trusted(self, home: Path, plan: Row, stop: Stop) -> FrameResult:
        """The direct route: ``Facility.direct`` with the program's ``launch`` and ``command``."""
    def signature(self, files: Files, profile: str, *, settings: Row | None = None) -> str:
        """``method.signature.over(files, base, profile, settings=settings)``. ``run`` and ``open`` use ``recorded(base,
        plan, files=...)``, which gives the same value for the same plan."""
    def run(self, src: Path, out: Path, /, *request: Any, expected: str, image: str, stop: Stop = None,
            progress: Callable[[], None] | None = None, settings: Row | None = None, capability: Row | None = None) -> Row:
        """1. ``plan(*request, expected, image)``. 2. ``capability = approve(plan, image, capability, stop=stop)``. 3. Work:
        on ``local``, the ``direct`` selector, only after ``fixture(files, subject)`` returned the same files; on an image,
        ``Facility.mounted(mounted(), image, role, frames.program("/tools/<collector>", flag when the switch is on,
        *positional, python="python3"), stall=stall(), limit=channel.maximum, refusals={1: codes.incomplete, **status
        table}, rejected=refusal, progress=progress)``. One is never replaced by the other.
        4. ``Facility.framed`` with ``canonical(plan)`` as the recipe, the signature of the
        staged source computed *before* the launch, ``codes.signature`` when the delivered manifest disagrees and
        ``codes.invalid`` when it cannot be read. 5. ``observe(log, plan, binary, capability)``; its ``ValueError`` becomes
        ``refusal(codes.report)``. Returns the receipt with ``executable``, ``placement`` and ``report``."""
    def open(self, src: Path, out: Path, /, *request: Any, expected: str, receipt: Row, prior: Row | None,
             settings: Row | None = None) -> AbstractContextManager[Inspection]:
        """1. Capture ``src``; refuse ``errors[0]`` unless its digest, ``expected`` and ``receipt[keys.source]`` agree. 2.
        Rebuild the plan from this request and the receipt's placement. 3. ``Facility.reopen(out, receipt, prior=prior,
        recipe=canonical(plan))``. 4. Load the manifest; refuse ``errors[1]`` unless it carries the ``recorded`` signature
        recomputed from the captured files. 5. ``outputs.recheck(receipt, plan)`` is ``observation``. The exceptions listed
        at ``Outputs.open`` become ``ValueError(errors[2])``; diagnostics on an application ``ValueError`` survive."""

class BoxCall(Protocol):
    def __call__(self, kind: str, image: str, seed: Files, images: list[bytes], request: Row, /, *,
                 login: str | None = None, stop: Stop = None) -> Row: ...
class EditBox(Part):
    """One request to a worker that may read a closed set of files and, when allowed, return a changed copy of it.
    Narrow protocol: ``modes`` are (scripted, self-check, connected). It names no tool, model or service."""
    tools: tuple[str, ...]
    def __init__(self, versions: Versions, app: Path, scripts: tuple[str, ...], *, entry: str, modes: tuple[str, str, str],
                 mounts: Isolation, launch: Callable[[], RunMounted],
                 broker: Callable[[], Callable[[], AbstractContextManager[Path]]], attachment: str, maximum: int,
                 stall: float, fixed: tuple[str, ...], listing: str) -> None:
        """``scripts`` are staged read-only from ``app``; ``tools`` is their names and ``ratchetworks_guest.py``, which the
        SDK adds. ``entry`` is one of them. The word for the direct placement is the producing Program's ``local``; when it
        has none, every request uses a worker. ``fixed`` are library files copied as inputs; ``listing`` receives the sorted
        names of the library's folder."""
    def stage(self, folder: Path) -> None:
        """Copy every tool into ``folder``."""
    def contribution(self, files: Files, *, unchanged: Files | None = None) -> dict[str, str]:
        """``infra.guest.contribution``: base64 by name; refuses a change when ``unchanged`` is given."""
    def reply(self, kind: str, image: str, seed: Files, images: list[bytes], request: Row, *, login: str | None = None,
              stop: Stop = None) -> Row:
        """1. Refuses ``"invalid credential policy"`` unless ``kind`` is declared and a login is given exactly for the
        connected mode. 2. Refuses ``"dedicated login required"`` unless the login is absolute and has the file name of
        the worker's ``private`` mount. 3. Inputs: ``attachment.format(i)`` for each image, and outside the self-check the
        library members, ``fixed`` and ``listing``. 4. ``Facility(editable, source="seed", tools="runner").reply(launch(),
        image, <worker with the private mount, or the last worker>, guest.program("/runner/<entry>", kind,
        python="python3"), ..., auxiliary=broker() and extras={private: login, socket folder: broker} only when connected,
        request=json, stall, limit=maximum)``. Private material is passed on no other path."""
    def handler(self, call: Callable[[], BoxCall], brief: Callable[[Row], str], schema: Row,
                scripted: Callable[[Row, Row, Files, Row], tuple[Row, Files] | Row], *, modes: tuple[str, str], edit: str,
                request: Callable[[Row], Row], invalid: str, require: tuple[str, str]) -> Callable[[Path, str, Row, Row,
                list[bytes], Event], Row]:
        """The served side of an ``Evaluator.edited``. Returns ``respond(root, mode, config, info, images, stop)``: 1.
        ``seed = book.seed(root, info)``. 2. ``query = {mode: "edit" or "read", prompt: brief(info), schema, images:
        ["/inputs/<attachment>" ...], **request(config)}``. 3. In ``modes[0]``: ``scripted(info, config, seed, query)``. A
        Row is the whole reply. A pair is an answer and files; when ``config["image"]`` is not ``local`` the files make a
        round trip through ``call`` in the scripted mode and must return unchanged (``"scripted transfer failed"``). 4. In
        ``modes[1]``: refuse ``require[1]`` unless ``info[require[0]]``; ``call()`` in the connected mode; a ``quota`` reply
        is returned as ``{status, quota}``; anything but ``ok`` refuses ``"unconfirmed worker"``; decode ``scripts``, the
        kit's name for the returned files. Another mode refuses ``invalid``. 5. ``guest.validate(answer, schema)``. 6.
        ``source = book.contribute(root, info, files, editable=info["stage"] == edit)``. Returns ``{status: "ok", quota,
        answer, source}``. One call, at most one worker entry."""


# ------------------------------------------------------------------------------------------------ participants (L2)
class Channel(Part):
    """Where issued material is kept and who may receive it. One value shared by the sender and the served side. (Not the
    packet estimate ``ratchetworks_sdk.Disclosure``, which keeps its name and meaning.)"""
    def __init__(self, session: str, directory: str, store: str, producer: str, recipient: str, mime: str,
                 signature: bytes = b"") -> None:
        """Channel accepts media types beginning with image/ or audio/. Use TextWire for text-only exchanges."""
    def single(self, message: str, refs: str, frame: int, turn: int, frames: int, member: int, decoded: int, encoded: int,
               wire: int, characters: int) -> SingleWire:
        """``Media(directory, store, producer, recipient, kind, mime, frame, turn, frames, 2, member, decoded, encoded,
        wire, characters)`` from ``infra.peer``: one block and the text. ``refs`` names the block's digest field."""
    def bundle(self, message: str, refs: str, frame: int, turn: int, frames: int, counts: tuple[int, int], member: int,
               decoded: int, encoded: int, wire: int, characters: int) -> BundleWire:
        """The same with ``counts[1] + 1`` blocks. Refuses counts that are not ``0 < least <= most``."""
class SingleWire(Part):
    media: Media
class BundleWire(Part):
    media: Media
    counts: tuple[int, int]
class TextWire(Part):
    """Text both ways. No store, attachment, image capability or media claim exists. ``key`` is the packet's own digest."""
    def __init__(self, session: str, recipient: str, message: str, *, frame: int, limit: int,
                 key: str = "ticket") -> None: ...
class Permission(Part):
    """One scripted ACP permission request, sent when ``when(config)``: a protocol witness. It grants nothing."""
    def __init__(self, when: Callable[[Row], bool], call: str, title: str, option: str, label: str) -> None: ...
class Reading(Part):
    """The usual meaning of an answer, declared instead of written as a ``judge`` hook. A pattern that needs more keeps the
    hook; a pattern with both is refused (``TypeError``). ``decision`` is the answer field and ``hold`` the word in it that
    stops; ``text`` is the field that must not be blank; ``items`` is (list field, longest item). In this order: 1.
    ``unusable`` alone when the text is blank, an item is blank or too long, or a source is present on anything but an edit
    or missing on one. 2. When ``answer[decision] == hold``: ``rejection = ["HELD", held[0], source or None]``, with
    ``defect = held[1]`` on an edit and ``held[0]`` on an assessment. 3. On an edit ``note = answer[text]``. 4. Otherwise
    ``review`` is the answer, and with ``flag = (packet section, field)`` also ``{field:
    bool(info[section].get(field))}``."""
    def __init__(self, decision: str, hold: str, *, text: str, items: tuple[str, int] | None = None, unusable: str,
                 held: tuple[str, str], flag: tuple[str, str] | None = None) -> None: ...
class FailurePacket(Part):
    """The reply when a released worker fails: ``{status: "failed", **fields, error: text}``. ``exited`` is formatted with
    ``code`` for ``WorkerFailed``; ``invalid`` with ``type`` for ``ValueError`` and ``TimeoutError``. No other exception
    becomes a reply."""
    def __init__(self, fields: Row, exited: str, invalid: str) -> None: ...
class Assigned(Protocol):
    """The fields a revising evaluator's reply model must have. The model and its answer type are the application's."""
    ticket: str
    status: Any
    quota: Any
    answer: Any
    source: str | None
    error: str | None

class Evaluator(Part):
    """A participant and its service, declared once. The sending side, the process command and the served side all read
    this object, so subject, message name, digests and limits cannot disagree. Both sides still verify what they receive.

    The reviewed launcher supplies the arguments to ``ratchetworks_sdk/editions/_serve.py`` in the installed package.
    The child puts the folder of ``location`` first on its path, imports the module by name and verifies its exact file.
    It requires exactly one Evaluator called ``name`` at that location and serves one prompt with ``infra.peer.LocalPeer``.
    Paths and names come from the reviewed command line, never from a message."""
    exchange: Exchange
    modes: frozenset[str]
    @property
    def media(self) -> Media:
        """The wire's media terms. ``TypeError`` for a text-only evaluator, which has none."""
    @classmethod
    def single(cls, location: str, name: str, modes: Iterable[str], result: type[BaseModel],
               scripted: Callable[[str, Row], tuple[str, str | None]], *, describe: Callable[..., Row] | None = None,
               configured: tuple[str, Callable[[Row], Row], Callable[[Row, str, str], tuple[str,
               str | None]]] | None = None,
               initial: str, missing: str | None = None, invalid: str, key: str, pattern: str, timeout: int,
               wire: SingleWire | TextWire) -> Evaluator:
        """One question, one answer. ``scripted(mode, info)`` returns (native stop reason, reply text or None).
        ``configured`` is (mode, config checker, answer function) for a mode that takes a config; only that mode does.
        ``missing`` is a mode served without the attachment capability. Exchange: with media ``Exchange(media, result,
        key="identity", refs=refs, occurrence=True, signature, text_limit)``; with text ``Exchange(None, result, recipient,
        key=key)``.
        Serving: ``scripted(mode, info)``, or in the configured mode ``answer(config, text, encoded block)`` on a worker
        thread, with traffic recording off. The recorded prompt event has ``key``, revision, identity, ``refs`` and size."""
    @classmethod
    def edited(cls, location: str, name: str, modes: tuple[str, ...], result: type[BaseModel],
               validate: Callable[[Row, str, Row], None],
               respond: Callable[[Path, str, Row, Row, list[bytes], Event], Row], *, brief: Callable[[Row], str],
               group: str, stages: tuple[str, str, str], sealed: tuple[str, ...] = (), rank: Callable[[Row], Rank],
               record: tuple[str, ...] = (), send: Callable[[Row], Row],
               environment: tuple[str, ...] = (), permission: Permission | None = None, failure: FailurePacket,
               wire: BundleWire | TextWire) -> Evaluator:
        """A participant that judges a version and proposes the next one. Every turn is a fresh ACP v1 session, and only
        ``respond`` on the trusted side touches the candidate's slots. ``stages`` are (edit, judge, first look); the
        first is the word ``edit``, which ``Trial.prepare`` writes. With a TextWire there are no views,
        blocks or media store, and a dossier that adds a file is refused. ``sealed`` names the packet fields that travel
        with their own ``<name>_sha256``; the served side refuses one that does not match. ``rank`` orders reviews, best
        first, for the packet and for the reviewed pattern alike. ``validate(plan, mode, config)`` runs when an order is
        read. ``send(config)`` is the part of the config the process receives as an argument; the packet carries everything
        else. ``environment`` names the variables passed on, empty when unset; the child sees no others.

        Serving, in this order: 1. Refuse ``"bad assignment"`` unless the stage is declared, ``info[group]`` is an
        identifier, the revision an integer, and the blocks match ``views`` within ``counts`` (none for text). 2. Record the
        prompt: stage, group, revision, identity, ticket, views, ``record`` fields, repair, parent source, digest of
        ``brief(info)``. 3. ``permission`` when it applies, recording the outcome. 4. ``respond(root, mode, config, info,
        images, stop)`` on a worker thread; ``root`` is the parent of the working directory, because the client starts the
        child in ``<root>/peer``. ``failure`` for the released errors it lists. 5. Add the ticket, answer with strict JSON
        and record status, ticket and source."""
    def profile(self, root: Path, mode: str | None = None, config: Row | None = None) -> AgentProfile:
        """``Exchange.local`` uses the installed ``ratchetworks_sdk/editions/_serve.py`` with arguments supplied by the
        reviewed launcher. For ``edited``, the configuration passes through ``send`` before encoding with sorted keys.
        For ``single``, an unknown mode or a missing or unexpected configuration is refused. The configured mode runs
        its configuration checker again.

        Bind the profile under the reviewed participant name. Use only nonsecret configuration and environment values.
        Selected values can appear in process arguments and durable declarations."""
    def action(self, root: Path, make_input: Callable[[Row], tuple[Any, ...]], *, issued: bool = False) -> Agent:
        """``single`` only. ``make_input(state)`` returns (key value, revision, identity, block, *current). Refuses
        ``"invalid review envelope"`` unless the key matches ``pattern``, the revision is a nonnegative integer, the block
        is bytes and there is at most one ``current``. Packet: those fields, ``describe(key, *current)`` and the block's
        digest under ``refs``. With a TextWire the tuple has no block and nothing is issued to a store. Returns
        ``rw.Agent(recipient, channel.direct, dict, result, timeout=timeout)``."""
    def dossier(self, book: Book, root: Path, state: Row, *, lookup: Callable[[Path, Row], Row]) -> Dossier:
        """``edited`` only. A packet builder for one version of one subject. ``lookup`` reads a verified record. The largest
        single file is the wire's ``member`` limit; the service, message group and rank are the evaluator's own."""

class Dossier:
    """Optional helper for a revision packet. Narrow: it assumes numbered revisions and a review history. It chooses no
    file: the application adds each one."""
    report: Row
    folder: Path
    def add(self, folder: Path, report: Row, key: str, label: str) -> None:
        """Verify the file against ``report["files"][key]`` within the member limit, then append it and ``{name: label,
        sha256}``."""
    def compare(self, *, original: Iterable[tuple[str, str]], previous: str, label: str) -> None:
        """For the first review and then the best by ``rank``, once each and skipping this revision: revision 0 adds every
        ``original`` (file, label) pair, any other adds its ``previous`` file with ``label % revision``."""
    def ticket(self, order: Row, /, *, history: int, **fields: Any) -> tuple[Row, list[bytes]]:
        """The packet, in this field order: group, stage, revision, attempt, refresh, identity, the record's source, views,
        the last ``history`` entries, then ``fields`` as written, each one that the evaluator declared ``sealed`` followed
        by its ``<name>_sha256``, and ``order_sha256 = digest(order)``. Refuses ``"protected packet field"`` for a name that
        is already in the packet and ``"missing sealed field"`` for one that was not given. On an edit with a repair, the
        adverse record is verified and ``repair`` gains ``verified_incumbent`` and ``verified_source``. The evaluator's
        ``brief(info)`` runs once so that its own size limit applies before anything is issued. Last, ``ticket =
        digest(info)``."""


# ------------------------------------------------------------------------------------------------ units of work (L3)
Role: TypeAlias = "Callable[[S], S] | Fragment | Cell | Refinement | Assembly | ExecutionPlan | Station[S] | Lowerable"
def issue(ctx: Context) -> bool:
    """``Trial.issue``: the current value records an unresolved defect."""
def incumbent(ctx: Context) -> bool:
    """``Trial.incumbent``: an assessed earlier record exists."""

class Station(Part, Generic[S]):
    """One unit of work and, only when asked for, what may surround it. It needs no Book, evaluator, agent, tool or file.
    The bound factory or managed application owns the durable root."""
    def __init__(self, work: Role[S], *, initial: Role[S] | None = None, prerequisite: Role[S] | None = None,
                 inspect: Role[S] | None = None, evaluate: Role[S] | None = None, finish: Role[S] | None = None,
                 issue: Guard | None = None, fallback: Retain | None = None, allowance: Allowance | None = None,
                 quota: Quota | None = None, change: Revision | Role[S] | None = None, again: Guard | None = None) -> None:
        """``TypeError`` unless ``change`` and ``again`` come together. An omitted role has no node, edge, charge or
        permission in the lowered graph."""
    def lower(self, scope: Scope) -> Cell | Refinement:
        """Each role: a function becomes ``scope.step(<role name>, f)``; an ExecutionPlan its fragments, whose probe fills
        ``prerequisite`` (``TypeError`` if both are given); a Station its own lowering; anything else is used as it is.
        Lowering uses ``Cell.of(scope, ...)``, then ``Refinement.of(cell, change=change, again=again)`` when there is a
        change. Lowering under two scopes gives two independent placements."""
    def demand(self, scope: Scope, /, *, limits: Mapping[str, int] | None = None) -> Demand:
        """``editions.demand`` of the actual lowering under the caller supplied typed scope; no invented state or revision."""
    @staticmethod
    def reviewed(records: Book, *, route: str, window: int, claim: str, work: tuple[str, str], assessment: tuple[str, str],
                 statuses: tuple[str, str, str], waiting: Mapping[str, str],
                 refusal: type[Exception], settings: str | None = None, probe: Probe | None = None) -> Reviewed:
        """Opt in to recorded, assessed attempts. Every pattern and mode built from one call commits the same sealed
        envelope through ``records``. ``work`` and ``assessment`` are (node or participant name, charge);
        ``statuses`` are (ready, needs review, skipped); ``waiting`` has exactly the keys ``owner``, ``allowance``,
        ``quota`` and ``skip`` and gives the word an operator sees while a decision of that kind is open; ``settings`` names
        the optional plan field of program options. Lowers nothing."""
class Workshop(Generic[S]):
    """The subclass form of the same thing: override ``work``. No instance state, so a second visit cannot see the first."""
    @staticmethod
    def work(state: S) -> S: ...
    def station(self) -> Station[S]:
        """``Station(type(self).work)``."""

class Probe(Part):
    """A prerequisite run, present only when ``plan[settings][option]`` is true. Its own node ``probe``, charge and time
    limit. ``check(plan[settings], placement, stop=stop)`` returns the evidence handed to the work as ``capability``.
    ``placement`` is ``config[placement]`` in a revising pattern and the producing program's ``local`` word in a direct
    one."""
    def __init__(self, option: str, charge: str, check: Callable[..., Row | None]) -> None: ...
class Outcomes(Part):
    """Evidence words of the reviewed pattern for its own states. They describe the pattern, not a domain."""
    def __init__(self, *, rejected: str = "TECHNICAL_REJECTION",
                 unassessed: tuple[str, str] = ("UNASSESSED", "ASSESSMENT_UNAVAILABLE"),
                 repeated: tuple[str, str] = ("UNCHANGED", "UNCHANGED_SOURCE")) -> None: ...

class Rule:
    """The application's decisions for one placement, made by the SDK as ``rule(root, plan[, config])``. Hooks are pure
    unless stated and are called by position. A declaration whose hook is missing is a ``TypeError`` naming it, before any
    design exists."""
    root: Path
    plan: Row
    trial: Trial
    def subject(self, v: Row, /) -> Row:
        """What a person deciding about ``v`` is shown."""
    def more(self, c: Context, /) -> bool:
        """Whether to make another version after an assessment."""
    def ready(self, v: Row, best: Row, /) -> object:
        """Whether the selected version is good enough; any true value means yes. ``best`` is the first eligible row by
        ``rank``; the latest is ``v["reviews"][-1]``. A score is not required. This is advice: only the native gate accepts."""
    def allowance_used(self, c: Context, /) -> bool: ...
    def diagnose(self, v: Row, category: str, code: str, detail: str, diagnostics: list[Row] | None,
                 proposal: bool) -> list[Row]:
        """Facts to record with a rejected attempt. ``diagnostics`` came with the refusal, if any did."""
    def failure(self, v: Row, category: str, code: str, *, provenance: Row | None = None,
                diagnostics: list[Row] | None = None,
                proposal: bool = False, reported: str | None = None, detail: str | None = None) -> Row:
        """Provided. Records the adverse attempt once. 1. ``text = detail or code``, cut to 500 characters for a
        ParameterRule. 2. ``rows = diagnose(v, category, code, text, diagnostics, proposal)``. 3. ``book.freeze(root, v,
        category, rows, provenance=..., proposal=..., reported=...)``. 4. Returns ``v`` with that issue appended to
        ``issues`` and ``defect`` set to ``text``."""
class ParameterRule(Rule):
    """The next version differs in values. No source files."""
    def packet(self, v: Row, /) -> tuple[Any, ...]: ...
    def interpret(self, v: Row, answer: Any, /) -> Row: ...
    def revise(self, v: Row, /) -> Row: ...
class SourceRule(Rule):
    """The next version differs in files that a participant edits."""
    config: Row
    def seed(self, v: Row, /) -> Row: ...
    def refused(self, v: Row, exc: Exception, /) -> Row: ...
    def judge(self, v: Row, answer: Row, reply: Any, info: Row, /) -> Row:
        """The meaning of an answered reply. ``answer`` is the reply's answer as plain data, ``reply`` the whole model.
        ``v`` holds the group, stage, revision, source, identity, lineage, reviews and history. Return it with exactly one
        of: ``defect`` alone (unusable answer; nothing else is recorded); ``defect`` and ``rejection = [category, code,
        source or None]`` (hold); on an edit, ``note``; otherwise ``review``, a Row that is recorded as given. Any other
        changed field is refused: ``"judgment outside its fields"``."""
    def fixable(self, c: Context, /) -> bool: ...
    def quota_stopped(self, c: Context, /) -> bool: ...
    def paused_edit(self, c: Context, /) -> bool: ...

class Reviewed(Part):
    """A record-backed pattern for work whose versions are offered for a decision. Two shapes, both optional."""
    window: int
    records: Book
    def direct(self, name: str, rule: type[ParameterRule], peer: Evaluator | None,
               perform: Callable[[], Callable[..., Row]], inspect: Callable[[], Callable[..., Row]], *,
               source: Path, request: Callable[[Row, Row], tuple[Any, ...]], rank: Callable[[Row], Rank],
               timeout: Callable[[Row], float], failed: str, lost: str, declined: str, skipped: str, skip: str,
               profile: Callable[[], Callable[..., AgentProfile]] | None = None,
               keep: tuple[str, ...] = (), announce: str | None = None, allowance: str | None = None,
               quota: str | None = None, refresh: Guard | None = None, preserve: Guard | None = None,
               outcomes: Outcomes = ...) -> Direct:
        """Work, check, assess, and perhaps change some values and repeat. Per placement ``(root, plan)``. Below, ``book``
        is the station's, ``args = request(plan, v)`` and ``options = {"settings": plan[settings]}`` when the plan has it.

        *work* (physical, ``ExecutionPlan`` with ``refusal``): print ``announce`` filled from the plan, the value and
        ``path`` (relative to ``root``); ``perform()(source, book.destination(root, v), *args, stop=stop, **options)``, plus
        ``capability=v.pop("capability")`` after a probe. A declared refusal records ``failure(v, failed, str(error))``.
        *inspect*: take ``provenance`` out of ``v``; ``inspect()(book.path(...), subject, provenance, source=source,
        requested=book.producer.recipe(source, *args, **options))``, without ``requested`` when the book has no producer.
        ``ValueError`` records ``failure(v, outcomes.rejected, str(error), provenance=provenance)``. Otherwise ``identity =
        book.commit(root, v, report, provenance, **{k: v[k] for k in keep})`` and ``peer.media.issue(root, [(identity,
        book.check(root, v, read=True))])`` (not for a text-only peer).
        *assess* (one native Agent; node and charge from ``assessment``): ``rule.packet``, then ``rule.interpret``. With
        ``peer=None`` there is no agent, media or charge and ``rule.interpret(v, None)`` is a plain step.
        *finish*: first *account*: when ``Trial.loss(v)`` says this version was never assessed, ``failure(v,
        outcomes.unassessed[0], v.get("defect", declined), provenance=<the record's>)``. Then ``rows = Trial.select(v)``,
        ready or needs review by ``rule.ready(v, rows[0])``, and ``attempts = book.inventory(rows, issues)``. Gates:
        ``allow`` asks ``allowance`` when ``rule.allowance_used``; a decline keeps the incumbent. ``refresh`` asks ``quota``
        once after a failed turn that satisfies ``refresh`` and then ``charged`` marks it. ``skip`` asks when nothing can be
        kept; approval accounts, sets the defect to ``skipped`` unless there is one, and yields an item without options. A
        text of None for ``allowance`` or ``quota`` removes that gate, its hook and its node; ``skip`` is always there,
        because a person must be able to end an item for which nothing can be kept. ``quota`` and ``refresh`` come together
        (``TypeError``). ``preserve`` keeps an incumbent while an issue is open.
        *revise* (charged by nothing extra): ``rule.revise`` while ``rule.more``. Lowering uses ``Cell.of`` and ``Refinement.of``.
        Nodes: work name, ``probe``, ``inspect``, participant, ``allow``, ``refresh``, ``charged``, ``lost``, ``skip``,
        ``skipped``, ``revise``, ``select``."""
    def revised(self, name: str, rule: type[SourceRule], peer: Evaluator, perform: Callable[[], Callable[..., Row]],
                inspect: Callable[[], Callable[..., Row]], *,
                source: Callable[[Path, str, int], Path], request: Callable[[Row, Row], tuple[Any, ...]],
                placement: str | None = None,
                forward: tuple[str, ...] = (), packet: Callable[[Path, Row, Row, Row], tuple[Row, list[bytes]]],
                judge: Reading | None = None, reject: Callable[[Exception], str], invalid: str, debit: str,
                timeout: Callable[[Row], float], turns: float, checks: float, skip: str, lost: str,
                announce: str | None = None, progress: str | None = None, allowance: str | None = None,
                quota: str | None = None, outcomes: Outcomes = ...) -> Revised:
        """The same, when a participant proposes the next source. ``timeout``, ``turns`` and ``checks`` are the seconds a
        run, an exchange and an inspection may take. The order of reviews is ``peer``'s ``rank``. ``TypeError`` unless there
        is exactly one of ``judge=`` and a ``judge`` method on the rule. Differences from ``direct``:

        *seed* is ``rule.seed``. *work* runs on ``source(root, subject, revision)`` with ``expected=v["source"]`` and
        ``stop``, plus ``image=config[placement]`` when a placement is named and a printer when ``progress`` is given; a
        ``ValueError`` before release-proof data exists becomes ``refusal(invalid)``, and ``rule.refused`` records it.
        *inspect* passes ``expected``, ``provenance``, the first review's verified report as ``baseline`` after revision 0,
        and each ``forward`` plan field that is present. The recorded code is the first diagnostic's, or ``reject(error)``.
        The commit also stores ``source``, ``note``, ``proposal`` and ``plan_sha256``. The assessment stage is then issued:
        the first look for revision 0, judge after that.
        *assess* and *edit* are exchanges on one channel (``scope.exchange``) with separate charges. Reply mapping, inside
        ``Trial.mapper`` over declared reads and writes only:
        1. not ok or no answer: ``defect = reply.error or "missing review"``. 2. ``judge`` or ``rule.judge``. A defect
        without a rejection is stored alone. 3. Otherwise append ``{stage, revision, **answer}`` to the history. 4. A
        rejection is stored with its defect. 5. On an edit the source must be a digest not in the lineage, else ``defect =
        "unchanged or repeated proposal"`` and ``outcomes.repeated``; then store proposal, proposed source and note. 6.
        Otherwise append the review with group, revision, identity, source, ticket and ``applied`` (the source after
        revision 0).
        *edit* is ``Revision.charged``: ``prepare`` issues, ``edit`` is charged ``debit``, and
        ``capture`` copies exactly the accepted proposal in its own admission. ``repair`` returns to the best version after
        a rejection while ``rule.fixable``.
        *lost*: ``detail = v.get("defect", lost)``. When this version was assessed and nothing is pending, only the defect
        is set. Otherwise one record: the pending rejection, or ``outcomes.unassessed``, with ``detail``; provenance comes
        from the version's record, or is absent when what failed was a proposal.
        Gates: ``allow``, ``skip`` and ``usage`` (then ``refreshquota``), the last also for an interrupted edit. Nodes
        added: ``seed``, ``assess``, ``prepare``, ``edit``, ``capture``, ``repair``."""

class Binding(Part):
    """Direct or Revised. Calling it places the pattern for one root and order and returns the Blueprint. That builds a
    declaration: no folder is made, no program found and nothing dispatched."""
    name: str
    def demand(self, plan: Row, config: Row | None = None, *, limits: Mapping[str, int] | None = None) -> Demand:
        """``editions.demand`` of the graph this order would have. Compare it with the formula given to ``limit``; it needs
        a limit for every charge on a cycle. Pure: the graph is built for the name ``/demand`` and no folder is made."""
    def limit(self, demand: Callable[[int, int], Demand], *, bytes: int | None = None) -> Mode:
        """One selectable mode: the budget for ``n`` items and ``m`` attempts in all, and the largest transfer. Without
        ``bytes`` it is the evaluator's largest decoded media, or its text limit when it has no media; a pattern without an
        evaluator must state it (``TypeError``). The formula is the application's own claim; ``demand`` below checks it."""
class Direct(Binding):
    def __call__(self, root: Path, plan: Row) -> Blueprint: ...
class Revised(Binding):
    def __call__(self, root: Path, plan: Row, config: Row) -> Blueprint: ...
    def after_seed(self, name: str, check: Callable[[Any, Row], Row]) -> Self:
        """A new definition with one more admitted step after ``seed``: ``check(rule, v)``."""
    def replace_seed(self, action: Callable[[Any, Row], Row]) -> Self:
        """A new definition whose ``seed`` step is ``action(rule, v)``; it may call ``rule.seed``."""
class Mode(Part):
    definition: Direct | Revised
    bytes: int


# ------------------------------------------------------------------------------------------------ systems (L4)
class ReviewPlan(Part):
    """Offers followed by a decision desk using ``SubjectReview.from_offers``. Usable with any child."""
    @classmethod
    def from_offers(cls, eligible: Eligible, validate: Callable[[Row], Row], gate: str, label: str, timeout: int,
                    revision: str, *, statuses: tuple[str, ...]) -> ReviewPlan: ...
    def serial(self, name: str, keys: Sequence[str], child: Blueprint, *, route: str, start: Begin, scope: tuple[str, ...],
               criterion: Criterion, bindings: tuple[str, ...], timeout: float, max_bytes: int) -> Blueprint:
        """``desk.serial(...)``: one task per key, each requiring the one before it; every offer precedes the desk."""
    def independent(self, name: str, keys: Sequence[str], child: Blueprint, *, route: str, start: Callable[[str], Row],
                    scope: tuple[str, ...], criterion: Criterion, bindings: tuple[str, ...], timeout: float,
                    max_bytes: int) -> Blueprint:
        """No task requires another, so a blocked key leaves the rest eligible; one child still runs at a time.
        1. Refuse empty or repeated keys. 2. ``rw.Plan("batch", "1", tasks, required=keys)`` with route ``<route>_<i>`` per
        key and no prerequisite. 3. One ``Batch.child`` per key whose return is refused unless it names exactly that key,
        once, and carries no decision. 4. ``WorkQueue`` with ``selection_grant=len(keys)`` and landing ``return``. 5. After
        native completion a step restores the declared order and requires the exact key set. 6. The same desk."""
class Series(Part):
    """Work over keys. ``serial``: each needs the previous. ``independent``: no order needed, one at a time.
    Overlap is neither of these: it needs separate claims, a grant per member and capacity, and is built directly with
    ``ClaimSet.member`` and ``FanOut`` from ``components.organization``. There is no third mode here."""
    def __init__(self, keys: tuple[str, ...], *, scope: tuple[str, ...], criterion: Criterion,
                 settle: Callable[[OrderResult], Disposition], mode: Literal["serial", "independent"], name: str = "queue",
                 returned: str = "settle", plan: tuple[str, str] = ("batch", "1")) -> None: ...
    def over(self, worker: Fragment | Cell | Refinement | Assembly, /) -> BoundSeries:
        """Return a new immutable, port-compatible worker-bound declaration. Worker at ("worker",); no execution."""
    @staticmethod
    def reviewed(name: str, start: Begin, validate: Callable[[Row], Row], *, scope: tuple[str, ...],
                 criterion: tuple[str, str], limits: Mapping[str, str | Callable[[Row], int]],
                 attempts: Callable[[Row], int], owner: str, horizon: Callable[[Row], float], modes: tuple[Mode, ...],
                 capacity: int = 1, deadline: float | None = None,
                 mode: Literal["serial", "independent"] = "serial") -> ReviewedSeries:
        """One reviewed child per key and one desk. ``limits`` names, for each reviewed order limit, the plan field to
        measure (length of a list, value of an integer) or a function; ``items`` is required and its field holds the keys.
        ``attempts(plan)`` is the most versions one key may have. ``owner`` is the question on the final gate, node
        ``owner``. Every mode must share one Book and station (``TypeError``)."""
class BoundSeries(Part):
    """Closed Series with an explicit worker. Uses the native graph and settlement rules."""
    series: Series
    worker: Fragment | Cell | Refinement | Assembly
    def lower(self) -> Fragment: ...
    def compose(self) -> Fragment: ...
    def demand(self, *, limits: Mapping[str, int] | None = None) -> Demand: ...
class ReviewedSeries(Part):
    modes: tuple[Mode, ...]
    def verify(self, root: Path, value: Row) -> Row:
        """Reconcile every item, then check every option again (``Book.verify_item``, ``Book.check``). Returns ``value``."""
    def select(self, mode: str) -> Mode:
        """Selection first looks for a matching Revised mode, then a Direct alternative. With no alternative it
        raises ValueError."""
    def design(self, root: Path, plan: Row, mode: str, agent: Row | None = None) -> Blueprint:
        """Detach plan and agent through ``plain``. Build the selected child; ``ReviewPlan.from_offers(Eligible(book.check),
        verify, "owner", owner, window, digest([mode, plan, agent]))``; then ``serial`` or ``independent`` over the keys
        with ``timeout=horizon(plan)`` and the mode's ``bytes``."""
    def demand(self, plan: Row, mode: str) -> Demand:
        """``n`` items, ``m = n * attempts(plan)``: the mode's formula, plus one turn, dispatch and probe charge per
        attempt when the probe is on."""
    def runtime(self, root: Path, plan: Row, mode: str, config: Row | None, revision: str, *, new: bool) -> Runtime:
        """The runtime uses ``Composition(capacity=self.capacity, max_bytes=choice.bytes)``. Agent bindings are empty
        unless the chosen definition declares a peer. It uses ``SQLiteStore(root/"private/run.db", create=new)``,
        the deployment revision, ``self.demand(plan, mode).budget(deadline=self.deadline)`` and ``unresolved_effects="hold"``."""
    def host(self, executable: str | None = None, *, source: str, without_host: tuple[str, ...] = (),
             only_in: Mapping[str, tuple[tuple[str, ...], str]] | None = None) -> Application:
        """The order reader for this series. In order: 1. ``plan = validate(spec["plan"])``. 2. Refuse ``"unregistered order
        field"`` unless the fields are ``mode``, ``plan`` and, exactly for a revising or configured mode, ``agent``. 3. A
        revising mode runs its evaluator's ``validate``; otherwise, for each ``only_in`` plan field that is set outside its
        modes, refuse its text; a configured mode then runs its config checker. 4. ``Specialization(mode, limits, (plan,
        mode, agent), {source: ..., <executable>: digest of that program on PATH, or None when absent or in
        without_host})``. Whether a mode is allowed at all is decided by the permit, not here."""


# ------------------------------------------------------------------------------------------------ applications (L5)
class Application(Part):
    """An installable program over any order reader. It needs no Series, Station, Book, evaluator or workspace."""
    @classmethod
    def of(cls, specialize: Callable[[Row], Specialization], *, initial: Callable[[], Row],
           validate: Callable[[Path, Row], object], check_request: Callable[[Path, Any], object],
           report: Report) -> Application: ...
    def validate(self, spec: Row) -> Specialization: ...
    def install(self, namespace: str, validate: Callable[[Row], Specialization], design: Callable[..., Blueprint],
                runtime: Callable[..., Runtime], extend: Callable[[Row, Row], Row] | None = None,
                render: Callable[[Path, Row], str] | None = None, *, workspace: bool = False) -> Recipe:
        """``components.managed.Deployment.recipe``. The three functions must be module-level functions of the
        application, because a permit names them as ``module.function`` with the digest of that file. From a reviewed
        series: the initial value is an empty undecided roster; ``validate`` is ``ReviewedSeries.verify``; a request on
        ``owner``, ``allow``, ``refresh`` or ``usage`` checks its subject's record again; the report shows the station's
        ``waiting`` words for those nodes and ``skip``, and lists work without a settlement: revision ``attempt + 1`` for
        ``prepare``, ``edit``, ``capture`` and an edit paused at ``usage`` (with the proposed source only at ``capture``),
        otherwise the current revision."""
class Start(Part):
    """How one start command makes its order. ``read(args)`` returns the plan, or a tuple of the plan and further parts;
    without it the plan is the JSON named by ``--plan``, passed through the Console's ``order``. ``config`` is what the
    order says about the participant: names of flags to copy, or ``f(args, image, login)``; None when the mode takes none.

    ``consent`` is a flag the person must type. ``engine`` adds ``--image`` and resolves it from the flag, ``variable`` or
    the default. ``private`` names the flag of a private folder; the login is that folder's file of the name the engine
    mounts privately. ``needs`` is (program, refusal) for a program that must be on PATH."""
    def __init__(self, read: Callable[[Namespace], Row | tuple[Any, ...]] | None = None, *,
                 config: tuple[str, ...] | Callable[[Namespace, str, str | None], Row] | None = None,
                 consent: str | None = None, engine: Isolation | None = None, variable: str | None = None,
                 private: str | None = None, notice: str | None = None,
                 checks: tuple[Callable[[str], object], ...] = (), needs: tuple[str, str] | None = None) -> None:
        """``TypeError``: ``variable``, ``private``, ``checks`` or a callable ``config`` without an ``engine``."""
class Preview(Part):
    """A verb that starts nothing. ``read`` is the same function its paid start uses, so the preview cannot describe a
    different order. ``names`` labels the parts ``read`` returned; ``facts(plan)`` adds computed lines."""
    def __init__(self, verb: str, read: Callable[[Namespace], tuple[Any, ...]], names: tuple[str, ...],
                 facts: Callable[[Row], Row] | None = None) -> None: ...
class Console(Part):
    """An operator command line over one Recipe using ``components.managed.Operator``. It knows ``resume``, ``decide``,
    ``cancel``, ``status`` and, with ``qualify``, ``test``. Every other verb and flag is the application's."""
    def __init__(self, recipe: Recipe, root: Path, show: Callable[[Path, Row], int], options: Callable[[str,
                 ArgumentParser], None], *, order: Callable[[Row, Namespace], Row] | None = None,
                 starts: Mapping[str, Start], preview: Preview | None = None, verbs: tuple[str, ...] = (),
                 plans: tuple[Path, *tuple[str, ...]] | None = None, reserved: tuple[str, ...] = (),
                 qualify: str | None = None) -> None:
        """``verbs`` take no batch name. ``plans`` is a folder and the names in it that may be used instead of a path; the
        first is the default. The flag's help is those names and ``or path to owner plan``. ``order(plan, args)`` completes
        and checks a plan that a start read from ``--plan``."""
    def parser(self) -> ArgumentParser:
        """``Operator.parser`` calls ``options(verb, command)`` for each start, preview and application verb. A verb in
        ``verbs`` gets no batch name. The SDK adds ``--plan`` to starts and preview when ``plans`` is given.
        An engine adds ``--image``. A declared consent flag is required."""
    def plan(self, args: Namespace) -> Row:
        """The JSON object named by ``--plan``."""
    def operate(self, args: Namespace) -> int:
        """Every order made here has the shape ``{mode, plan}`` or ``{mode, plan, agent}``. An application whose orders look
        different calls ``recipe.operate`` (components/managed.py) itself.

        The preview verb: check the batch name; print ``{batch, **dict(zip(names, read(args))), **facts(plan)}`` as JSON
        (two-space indent, non-ASCII kept); return 0. Otherwise ``recipe.operate`` under the operator lock. For a start,
        after the permit allowed the verb: 1. ``read``. 2. The image, then the login. 3. ``{mode: verb, plan, agent:
        {**config, **second part}}``, without ``agent`` when there is no config. 4. ``recipe.validator(spec)``. 5.
        ``needs``. 6. The engine accepts the private mount (infra/mounted.py), so a login that would be refused later is
        refused now. 7. ``notice``, then every check with the resolved image, in order. Start checks precede the drive.
        A failure later in the command can leave a reserved batch or a durable record. ``decide`` records exactly one
        answer to one request. The application handles its own ``verbs`` before calling this method, which refuses them."""
    def run(self, operate: Callable[[Namespace], int] | None = None) -> int:
        """Passes the selected action and a deferred test callback to ``Operator.run``. Only the test verb invokes the
        configured check."""

class Presets(Part):
    """Build-time sharing of some fields among named JSON files. Use it only when one person owns those fields in all of
    them. Files not named are never touched."""
    def __init__(self, folder: str, names: tuple[str, ...], *, after: str, common: Row) -> None: ...
    def expand(self, name: str, source: bytes) -> bytes:
        """Refuses a name not listed, a missing or repeated ``after`` key, and any ``common`` key already present, so a
        file cannot be expanded twice or silently overridden. Inserts ``common`` in its order right after ``after`` and
        encodes with two-space indentation, non-ASCII kept, and a final newline."""
class CarrierPlan(Part):
    """What one application archive contains: the source folder, the environment prefix, the operator's work folder, an
    overlay (from, to), accepted setting names and optional presets. Read by the application's own archive builder."""
    def __init__(self, source: str, namespace: str, work: str, *, overlay: tuple[str, str] | None = None,
                 settings: tuple[str, ...] = (), presets: Presets | None = None) -> None: ...
class Envelope(Part):
    """The ceilings one release will ask a person to grant. Numbers are written out on purpose: they are a second,
    independent statement of what the program may use, and a formula in the program must not move them."""
    def __init__(self, template: str, validator: str, runtime: str, *, workspace: bool, live: tuple[str, ...],
                 offline: tuple[str, ...], limits: Mapping[str, int], bindings: tuple[str, ...], capacity: int, bytes: int,
                 turns: int, dispatches: int, named: Mapping[str, int]) -> None: ...
    def __call__(self, release: str, app: Path, *, production: bool = False) -> Row:
        """``components.managed.Deployment.proposal(...)`` for the live or the offline modes. A proposal
        grants nothing. It becomes a permit only when someone else accepts its digest and supplies both separately; no
        function in this SDK writes a permit, and an offline proposal never contains a live mode."""
