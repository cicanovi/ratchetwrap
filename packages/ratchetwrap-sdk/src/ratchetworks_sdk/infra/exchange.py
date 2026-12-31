"""A local ACP turn's data relationship. Core owns sessions, grants and dispatch.

Both directions re-project from the admitted state. Preparation alone publishes
the listed byte strings. A matching answer is data for an existing transition,
never an authorization or an effect receipt.
"""
from copy import deepcopy
from dataclasses import dataclass
import json
from .material import digest, plain
from .checks import decode
from .peer import Media, attachment, _local_profile


def _pin(value):
    if type(value) is not str or len(value)!=64 or not all(x in "0123456789abcdef" for x in value):
        raise ValueError("expected an exact SHA-256 reference")
    return value


def _field(obj, name):
    return obj.get(name) if type(obj) is dict else getattr(obj,name,None)


@dataclass(frozen=True, slots=True)
class Exchange:
    """Ordered disclosure with either a fresh packet ticket or a pinned single input.

    For fresh tickets the message includes ordered references in `refs`, each
    with a sha256 field. The `ticket` hashes everything except the ticket itself.
    A single-input identity instead names an independently committed occurrence.
    In either case the recipient is fixed by the profile. Use different reviewed
    profiles for participants that must not share disclosure.
    """
    media: Media | None
    schema: type
    recipient: str | None = None
    refs: str = "views"
    key: str = "ticket"
    occurrence: bool = False
    signature: bytes = b""
    text_limit: int = 1 << 20

    def __post_init__(self):
        recipient=self.recipient
        if self.media is not None:
            if not isinstance(self.media,Media) or recipient not in (None,self.media.recipient):
                raise ValueError("foreign participant")
            recipient=self.media.recipient
        elif self.signature or self.occurrence:
            raise ValueError("text-only exchange has no material occurrence")
        if (not all(type(s) is str and s for s in (recipient,self.key,self.refs))
                or self.key==self.refs or not isinstance(self.schema,type)
                or type(self.signature) is not bytes or type(self.occurrence) is not bool
                or type(self.text_limit) is not int or self.text_limit<=0):
            raise ValueError("undeclared contract")
        object.__setattr__(self,"recipient",recipient)

    def bind(self,root,packet):
        if not callable(packet):
            raise TypeError("packet projection required")
        return _Channel(self,root,packet)

    def local(self,root,name,directory,module,*args,environment=()):
        """Construct the operation-scoped trusted local client, never its grant."""
        if self.media:
            return self.media.local(root,name,directory,module,*args,environment=environment)
        from ratchetworks import Communication
        return _local_profile(root,name,directory,module,*args,environment=environment,
            communication=lambda:Communication(result="single_message",strict_attribution=True))

    def handler(self,respond):
        """Install as the verification boundary of a LocalPeer before any tool runs."""
        if not callable(respond):
            raise TypeError("explicit local handler required")
        async def verified(peer,info,text,blocks):
            if plain(decode(text.encode(),limit=self.text_limit))!=plain(info):
                raise ValueError("packet disagrees with wire")
            decoded=self.receive(info,blocks)
            return await respond(peer,info,text,blocks,decoded)
        return verified

    def _references(self, info):
        if type(info) is not dict:
            raise ValueError("expected a packet object")
        identity=_pin(info.get(self.key))
        if self.occurrence:
            return (_pin(info.get(self.refs)),)
        if identity!=digest(plain({k:v for k,v in info.items() if k!=self.key})):
            raise ValueError("incorrect ticket")
        if self.media is None:
            if self.refs in info:
                raise ValueError("unexpected material")
            return ()
        refs=info.get(self.refs)
        if (type(refs) is not list or not 0<len(refs)<self.media.blocks
                or not all(type(item) is dict for item in refs)):
            raise ValueError("ordered references required")
        return tuple(_pin(item.get("sha256")) for item in refs)

    def parts(self,info,data):
        refs=self._references(info)
        if len(data)!=len(refs):
            raise ValueError("different attachment count")
        result=[]
        remaining=self.media.decoded if self.media else 0
        for i,(pin,raw) in enumerate(zip(refs,data,strict=True)):
            if (type(raw) is not bytes or not 0<len(raw)<=min(self.media.block_bytes,remaining)
                    or not raw.startswith(self.signature) or digest(raw)!=pin):
                raise ValueError("changed or oversized disclosure")
            remaining-=len(raw)
            key=info[self.key] if self.occurrence else digest(plain([info[self.key],i]))
            result.append((key,raw))
        return result

    def receive(self,info,blocks):
        """Verify an actual peer's decoded attachments before handing them to the handler."""
        refs=self._references(info)
        result=[]
        remaining=self.media.decoded if self.media else 0
        for pin,block in zip(refs,blocks,strict=True):
            data=attachment(block,mime=self.media.mime,digest=pin,signature=self.signature,
                            limit=min(self.media.block_bytes,remaining))
            remaining-=len(data)
            result.append(data)
        return result

    def validate(self,reply):
        if type(reply) is not self.schema:
            raise ValueError("unexpected reply type")
        if hasattr(self.schema,'model_validate'):
            try:
                raw=reply.model_dump(mode="python",warnings="error")
            except Exception as exc:
                raise ValueError("invalid reply fields") from exc
            checked=self.schema.model_validate(raw,strict=True)
            if plain(checked.model_dump(mode="python",warnings="error"))!=plain(raw):
                raise ValueError("lossy reply")
        return _pin(_field(reply,self.key))


@dataclass(frozen=True, slots=True)
class _Channel:
    contract: Exchange
    root: object
    packet: object

    def _project(self,state):
        before=plain(state)
        detached=deepcopy(state)
        info,data=self.packet(detached)
        if plain(detached)!=before:
            raise ValueError("packet projection changed committed fields")
        c=self.contract
        text=plain(info)
        if plain(decode(text,limit=c.text_limit))!=text:
            raise ValueError("lossy packet")
        return info,c.parts(info,data)

    def issue(self,state):
        info,parts=self._project(state)
        key=self.contract.key
        if any(row.get(key)==info[key] for row in state.get("turns",())):
            raise ValueError("already answered occurrence")
        if parts:
            self.contract.media.issue(self.root,parts)
        return dict(state,prepared=info[self.contract.key])

    def disclose(self,state):
        info,parts=self._project(state)
        c=self.contract
        if (info[c.key]!=state.get("prepared")
                or any(row.get(c.key)==info[c.key] for row in state.get("turns",()))):
            raise ValueError("changed disclosure")
        text=plain(info).decode()
        return c.media.plan(self.root,text,parts) if c.media else text

    def match(self,state,reply):
        """Match a typed response in its native integration. No write or retry."""
        info,_=self._project(state)
        c=self.contract
        key=c.validate(reply)
        if (key!=info[c.key] or key!=state.get("prepared")
                or any(f.get(c.key)==key for f in state.get("turns",()))):
            return None
        return info

    def capture(self,state,before,*,role):
        """Validate a split proposal against the committed pre-answer projection.

        The return is an ordinal, not an allocation. The admitted capture still
        has to verify the actual material and publish the new occurrence.
        """
        if (self.contract.occurrence or type(role) is not str or not role
                or type(state.get("turns")) is not list or not state["turns"]
                or type(state.get("history")) is not list or not state["history"]):
            raise ValueError("no issued proposal")
        n=state["attempt"]
        last=state["turns"][-1]
        key=_pin(state.get("proposal"))
        if (state["prepared"]!=key or state["incoming"]!=key or last["ticket"]!=key
                or last["status"]!="ok" or last["stage"]!=state["stage"] or last["stage"]!=role
                or last["revision"]!=state["revision"] or state["proposed"] in state["lineage"]
                or state.get("quota") or state.get("defect") or type(n) is not int
                or type(state["revision"]) is not int or not 0<=state["revision"]<=n
                or sum(t["ticket"]==key for t in state["turns"])!=1):
            raise ValueError("no current accepted proposal")
        _pin(state["proposed"])
        if plain(before)!=plain(dict(state,history=state["history"][:-1])):
            raise ValueError("unrelated proposal history")
        info,_=self._project(before)
        if info[self.contract.key]!=key or info["stage"]!=role or info["revision"]!=state["revision"]:
            raise ValueError("different proposal basis")
        return n+1

    def direct(self,state,*,issued):
        """Compatibility path for one independently committed input, without a ticket slot.

        The caller must invoke with issued=True in a pure mapper. The legacy
        combined publication boundary is retained for existing lower callers.
        """
        c=self.contract
        if not c.occurrence or type(issued) is not bool:
            raise ValueError("expected single input publication policy")
        info,parts=self._project(state)
        if not issued:
            c.media.issue(self.root,parts)
        return c.media.plan(self.root,json.dumps(info,sort_keys=True),parts)
