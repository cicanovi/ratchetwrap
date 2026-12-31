"""A local, single-request ACP v1 handler. Core owns the client and all grants."""
import asyncio
import base64
from dataclasses import dataclass, field
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import threading

from .checks import decode


@dataclass(frozen=True)
class Reply:
    reason: str
    text: str | None
    facts: dict = field(default_factory=dict)


def private(root, name):
    if not name or Path(name).name != name or name in ('.', '..'):
        raise ValueError('private directory name')
    path = Path(root).resolve() / name
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    st = path.lstat()
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.geteuid() or stat.S_IMODE(st.st_mode) != 0o700:
        raise ValueError("private ACP directory required")
    return path


def attachment(block, *, mime, digest, limit, signature=b''):
    if (block.mime_type != mime or type(block.data) is not str or type(limit) is not int
            or not 0 < len(block.data) <= 4*((limit+2)//3)):
        raise ValueError("foreign attachment")
    data = base64.b64decode(block.data,validate=True)
    if (len(data)>limit or not data.startswith(signature) or sha256(data).hexdigest()!=digest
            or base64.b64encode(data).decode()!=block.data):
        raise ValueError("attachment mismatch")
    return data


class LocalPeer:
    """One trusted handler per process. A reply is data, never approval or a work result."""
    def __init__(self, respond, *, session, mode, message, image=False, record=False, text_limit=1<<20):
        if (not callable(respond) or any(type(x) is not str or not x for x in (session, mode, message))
                or type(text_limit) is not int or text_limit <= 0):
            raise ValueError("explicit peer contract required")
        self.respond, self.session, self.mode, self.message = respond, session, mode, message
        self.image, self.audio, self.record, self.text_limit = image, False, record, text_limit
        self.stop = threading.Event()
        self.phase = 'new'

    @staticmethod
    def serve_edited(file, module, name, factory):
        """Compatibility entry point for existing local scripts taking mode and config on argv."""
        from sys import argv
        from ..editions._serve import main
        if not module.isidentifier():
            raise ValueError("expected a sibling module")
        main([str(Path(file).resolve(strict=True).with_name(module + ".py")), name, *argv[1:]], factory)

    def mark(self, event, **facts):
        if self.record:
            with Path("traffic.jsonl").open("a") as log:
                print(json.dumps(dict(event=event,mode=self.mode,pid=os.getpid(),**facts),
                                 allow_nan=False),file=log)

    def on_connect(self, conn):
        self.conn = conn

    async def initialize(self, protocol_version, **_):
        if type(protocol_version) is not int or protocol_version!=1 or self.phase!='new':
            raise ValueError("expected ACP v1 once")
        self.phase='initialized'
        self.mark("initialize",version=1)
        return dict(protocolVersion=1, agentCapabilities=dict(
            promptCapabilities=dict(image=self.image, audio=self.audio), sessionCapabilities=dict(close={})))

    async def new_session(self, cwd, mcp_servers, **_):
        if mcp_servers or cwd!=os.getcwd() or self.phase!='initialized':
            raise ValueError("unexpected delegation or session")
        self.phase='open'
        self.mark("new",mcp_count=0)
        return dict(sessionId=self.session)

    async def prompt(self, session_id, prompt, **_):
        from acp.schema import SessionNotification
        if session_id!=self.session or self.phase!='open' or not prompt or self.stop.is_set():
            raise ValueError("one prompt per session")
        self.phase='sent'
        text,*blocks=prompt
        if any(not (self.image and b.type == "image" or self.audio and b.type == "audio") for b in blocks):
            raise ValueError("undeclared attachments")
        info=decode(text.text.encode(),limit=self.text_limit)
        reply=await self.respond(self, info, text.text, blocks)
        if self.stop.is_set():
            return dict(stopReason="cancelled")
        if type(reply) is not Reply:
            raise TypeError('Reply required')
        if reply.text is not None:
            note=SessionNotification.model_validate(dict(sessionId=session_id,update=dict(
                sessionUpdate="agent_message_chunk",messageId=self.message,
                content=dict(type="text",text=reply.text))))
            await self.conn.session_update(session_id=session_id,update=note.update)
        self.mark("stop", **(reply.facts or dict(reason=reply.reason)))
        return dict(stopReason=reply.reason)

    async def cancel(self, session_id, **_):
        if session_id!=self.session:
            raise ValueError("foreign cancellation")
        self.stop.set()

    async def close_session(self, session_id, **_):
        if session_id!=self.session or self.phase not in ("open","sent"):
            raise ValueError("foreign or duplicate close")
        self.phase='closed'
        self.mark("close")
        return {}

    def serve(self, *, frame):
        from acp import run_agent
        asyncio.run(run_agent(self,stdio_buffer_limit_bytes=frame))


@dataclass(frozen=True)
class Media:
    """Declared single-producer disclosure. Planning never issues a reference."""
    directory: str
    store: str
    producer: str
    recipient: str
    kind: str
    mime: str
    frame: int
    turn: int
    frames: int
    blocks: int
    block_bytes: int
    decoded: int
    encoded: int
    wire: int
    characters: int

    def __post_init__(self):
        if self.kind not in ("image", "audio") or not self.mime.startswith(self.kind + "/"):
            raise ValueError("reviewed media type required")
        if (Path(self.directory).name != self.directory or self.directory in ("", ".", "..")
                or any(type(s) is not str or not s.strip() for s in (self.store,self.producer,self.recipient))):
            raise ValueError("explicit local release scope required")
        budgets = (self.frame,self.turn,self.frames,self.blocks,self.block_bytes,self.decoded,
                   self.encoded,self.wire,self.characters)
        if any(type(n) is not int or n <= 0 for n in budgets):
            raise ValueError("positive explicit transport limits required")

    def contract(self, root, *, prepare=False):
        from ratchetworks import ArtifactStore, Communication, WireOptions
        folder = private(root,self.directory) if prepare else Path(root).resolve()/self.directory
        capabilities = ("promptCapabilities."+self.kind,"sessionCapabilities.close")
        return Communication(wire=WireOptions(required=capabilities, allowed=capabilities,
                frame_bytes=self.frame, turn_bytes=self.turn, frame_count=self.frames),
            inputs=("text",self.kind), mime_types=(self.mime,), stores=(ArtifactStore(str(folder),self.store),),
            producers=(self.producer,), result="single_message", strict_attribution=True,
            max_blocks=self.blocks, max_block_bytes=self.block_bytes, max_decoded_bytes=self.decoded,
            max_encoded_bytes=self.encoded, max_wire_bytes=self.wire, max_characters=self.characters)

    def _release(self, occurrence):
        return dict(producer=self.producer, recipient=self.recipient, occurrence=occurrence,
                    kind=self.kind, mime_type=self.mime)

    def issue(self, root, parts):
        items = tuple(parts)
        if (not 0 < len(items) < self.blocks or len({k for k,_ in items})!=len(items)
                or any(type(data) is not bytes or not 0<len(data)<=self.block_bytes for _,data in items)
                or sum(len(data) for _,data in items)>self.decoded):
            raise ValueError("material is outside the declared envelope")
        store, = self.contract(root,prepare=True).stores
        return tuple(store.put(data,**self._release(key)) for key,data in items)

    def plan(self, root, text, parts):
        from ..utilities.packets import IssueArtifact, plan_packet
        contract=self.contract(root)
        store,=contract.stores
        refs=(IssueArtifact(store=store,**self._release(key)).intention(data) for key,data in parts)
        return plan_packet(self.recipient,contract,text,*refs).packet

    def local(self, root, name, directory, module, *args, environment=()):
        """Public local trusted-script profile. Policy selects every argument."""
        return _local_profile(root,name,directory,module,*args,environment=environment,
                             communication=lambda:self.contract(root,prepare=True))


def _local_profile(root,name,directory,module,*args,environment=(),communication):
    """One local script with an explicit environment and native v1 transport."""
    from ratchetworks import AgentProfile
    import sys
    script = Path(module).resolve(strict=True)
    if (not script.is_file() or script.suffix!=".py" or type(environment) is not tuple or
            any(not k.isidentifier() or type(v) is not str for k,v in environment)):
        raise ValueError("declared Python script and environment required")
    env=tuple(k+'='+v for k,v in environment)
    command=("/usr/bin/env","-i",*env,sys.executable,"-I","-B",str(script),*args)
    return AgentProfile(name, command, str(private(root,directory)),
                        trusted_local=True, communication=communication())


def loopback(port, resource, request, *, timeout, limit):
    """A bounded local POST. No provider, DNS, auth, redirect, environment proxy or callback."""
    from http.client import HTTPConnection
    import re
    if (type(port) is not int or not 1024<=port<=65535
            or not re.fullmatch(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*",resource)
            or type(timeout) is not int or timeout<=0 or type(limit) is not int or limit<=0):
        raise ValueError("reviewed numeric loopback and simple local resource required")
    connection=HTTPConnection("127.0.0.1",port,timeout=timeout)
    try:
        connection.request("POST",resource,json.dumps(request,allow_nan=False),{"Content-Type":"application/json"})
        resp=connection.getresponse()
        if resp.status!=200:
            raise ValueError("local service unavailable")
        length=resp.getheader("Content-Length")
        if length is not None and (resp.chunked or not length.isdecimal() or int(length)>limit):
            raise ValueError("invalid length declaration")
        raw=resp.read(limit+1)
        if len(raw)>limit or (length is not None and len(raw)!=int(length)):
            raise ValueError("excess or incomplete response")
        return raw
    finally:
        connection.close()
