"""Child process of one participant: ``python -I -B _serve.py <location> <name> <mode> [config]``. Serves one prompt.

The path, the name and the mode come from the reviewed command line of the parent, never from a message.
"""
import asyncio
from hashlib import sha256
from importlib import import_module
import json
from pathlib import Path
import sys

from ratchetworks_sdk.editions._peers import Evaluator, Single, TextWire
from ratchetworks_sdk.infra.checks import decode
from ratchetworks_sdk.editions._parts import _plain
from ratchetworks_sdk.editions._values import digest
from ratchetworks_sdk.infra.mounted import WorkerFailed
from ratchetworks_sdk.infra.peer import LocalPeer, Reply


def find(location, name):
    path = Path(location)
    if not path.is_absolute() or path.resolve(strict=True) != path or path.suffix != ".py" or not path.stem.isidentifier():
        raise ValueError("an absolute module file is required")
    sys.path.insert(0, str(path.parent))
    module = import_module(path.stem)
    if Path(module.__file__ or "").resolve() != path:
        raise ValueError("another module has this name")
    found = {id(x): x for x in vars(module).values() if isinstance(x, Evaluator) and x.name == name}
    if len(found) != 1:
        raise ValueError("expected one evaluator of this name")
    participant = next(iter(found.values()))
    if participant.location != path:
        raise ValueError("foreign participant")
    return participant


def single(evaluator, terms, config):
    async def answer(peer, info, text, blocks, material):
        facts = {} if isinstance(evaluator.wire, TextWire) else {
            evaluator.wire.refs: info[evaluator.wire.refs], "decoded": len(material[0])}
        if not isinstance(evaluator.wire, TextWire):
            import re
            if (type(info.get(terms.key)) is not str or not re.fullmatch(terms.pattern, info[terms.key])
                    or type(info.get("revision")) is not int or info["revision"] < 0):
                raise ValueError("invalid review envelope")
        peer.mark("prompt", **{terms.key: info[terms.key]}, revision=info.get("revision"),
                  identity=info.get("identity"), **facts)
        if terms.configured is not None and peer.mode == terms.configured[0]:
            return Reply(*await asyncio.to_thread(terms.configured[2], config, text, blocks[0].data if blocks else ""))
        return Reply(*terms.scripted(peer.mode, info))
    return answer


def edited(evaluator, terms, config):
    from acp.schema import PermissionOption, ToolCallUpdate
    wire, key, group = evaluator.wire, evaluator.exchange.key, terms.group
    text_only = isinstance(wire, TextWire)

    def acceptable(info, blocks):
        views = [] if text_only else info[wire.refs]
        least, most = (0, 0) if text_only else wire.counts
        return (info.get("stage") in terms.stages and type(info.get(group)) is str and info[group].isidentifier()
                and type(info.get("revision")) is int and info["revision"] >= 0 and least <= len(blocks) == len(views) <= most
                and all(n in info and info.get(n + "_sha256") == digest(info[n]) for n in terms.sealed))

    async def answer(peer, info, text, blocks, material):
        if not acceptable(info, blocks):
            raise ValueError("bad assignment")
        ticket = info[key]
        shown = {} if text_only else {wire.refs: info[wire.refs]}
        kept = {n: info[n] for name in terms.sealed for n in (name + "_sha256", name)}
        peer.mark("prompt", stage=info["stage"], **{group: info[group]}, revision=info["revision"], identity=info["identity"],
                  **{key: ticket}, **shown, **kept, **{n: info.get(n) for n in terms.record}, repair=info.get("repair"),
                  parent_source=info["source"], brief_sha256=sha256(terms.brief(info).encode()).hexdigest())
        ask = terms.permission
        if ask is not None and ask.when(config):
            result = await peer.conn.request_permission(
                session_id=wire.session, tool_call=ToolCallUpdate(toolCallId=ask.call, title=ask.title),  # type: ignore[call-arg]
                options=[PermissionOption(optionId=ask.option, kind="allow_once", name=ask.label)])  # type: ignore[call-arg]
            peer.mark("permission", outcome=result.outcome.model_dump(mode="json", by_alias=True, exclude_none=True))
        try:
            reply = dict(await asyncio.to_thread(terms.respond, Path.cwd().parent, peer.mode, config, info, material, peer.stop))
        except WorkerFailed as exc:
            reply = dict(_plain(terms.failure.fields), status="failed", error=terms.failure.exited.format(code=exc.code))
        except (ValueError, TimeoutError) as exc:
            reply = dict(_plain(terms.failure.fields), status="failed", error=terms.failure.invalid.format(type=type(exc).__name__))
        reply[key] = ticket
        facts = {"status": reply["status"], key: ticket, "source": reply.get("source")}
        return Reply("end_turn", json.dumps(reply, allow_nan=False), facts)
    return answer


def main(argv, editor_factory=None):
    location, name, mode, *rest = argv
    evaluator = find(location, name)
    terms, wire = evaluator.terms, evaluator.wire
    live = isinstance(terms, Single) and terms.configured is not None and mode == terms.configured[0]
    if mode not in evaluator.modes or len(rest) != int(live or not isinstance(terms, Single)):
        raise ValueError("unregistered mode")
    config = decode(rest[0].encode()) if rest else None
    if rest and type(config) is not dict:
        raise ValueError("configuration object required")
    text_only = isinstance(wire, TextWire)
    kind = None if text_only else wire.media.kind
    if isinstance(terms, Single):
        if editor_factory is not None:
            raise ValueError("an editing participant is required")
        if live:
            config = terms.configured[1](config)
        if mode == terms.missing:
            kind = None
        handler = single(evaluator, terms, config)
    else:
        handler = edited(evaluator, terms, config)
    options = dict(session=wire.session, mode=mode, message=wire.message, image=kind == "image",
                   text_limit=evaluator.exchange.text_limit)
    checked = evaluator.exchange.handler(handler)
    if editor_factory is not None:
        peer = editor_factory(checked, **options)
    else:
        peer = LocalPeer(checked, record=not live, **options)
    peer.audio = kind == "audio"
    peer.serve(frame=wire.frame if text_only else wire.media.frame)


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (ValueError, TypeError, ImportError, OSError) as error:
        raise SystemExit(64) from error
