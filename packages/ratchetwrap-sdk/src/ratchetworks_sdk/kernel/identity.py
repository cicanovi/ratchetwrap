"""A declaration format only. Runtime values and captures belong to Core."""
from __future__ import annotations
from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
import enum
import hashlib
import inspect
import json
import re
import types
import typing
from pathlib import PurePath

from pydantic import BaseModel, TypeAdapter

OMITTED = object()
_SECRET = re.compile(r"(^|_)(secret|credential|password|api_key|access_token|private_key|authorization_header)($|_)",re.I)


def dump(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False,
                      sort_keys=True, separators=(",", ":"))


def _name(f):
    return f"{f.__module__}.{f.__qualname__}"


def schema(t):
    if t is None:
        return None
    name = _name(t) if isinstance(t,type) else str(t)
    if " at 0x" in name:
        raise ValueError("unversioned schema")
    try:
        shape = TypeAdapter(t).json_schema()
    except Exception:
        shape = "native validation pending"
    return {"name":name, "args":[schema(a) if isinstance(a,type) else str(a)
                                  for a in typing.get_args(t)], "shape":shape}


def encode(x, *, durable=False, declared=False):
    def enc(v):
        return encode(v, durable=durable, declared=declared)
    if x is OMITTED:
        return ["omitted"]
    if type(x) is bytes:
        return ["public-bytes",len(x),hashlib.sha256(x).hexdigest()]
    if isinstance(x,enum.Enum):
        return ["enum",_name(type(x)),x.name]
    if type(x) in (str,float,int,bool,type(None)):
        if isinstance(x,str) and " at 0x" in x:
            raise ValueError("address in configuration")
        return [type(x).__name__,x]
    if isinstance(x, Pin):
        return ["pinned",x.symbol,x.revision,json.loads(x.settings)]
    if isinstance(x,Mapping):
        if any(isinstance(k,str) and _SECRET.search(k) for k in x):
            raise ValueError("supply a public reference, never secret material")
        return ["mapping",[[enc(k),enc(v)] for k,v in x.items()]]
    if isinstance(x,(tuple,list)):
        return [type(x).__name__,[enc(v) for v in x]]
    if isinstance(x,(set,frozenset)):
        return [type(x).__name__,sorted((enc(v) for v in x),key=dump)]
    if isinstance(x, PurePath):
        return ["path",str(x)]
    if isinstance(x,type) or typing.get_origin(x) is not None:
        return ["schema",schema(x)]
    if isinstance(x,BaseModel):
        return ["model",_name(type(x)),enc(x.model_dump(mode="python"))]
    if callable(x):
        regular = (inspect.isfunction(x) and x.__closure__ is None
                   and x.__name__ != "<lambda>" and not x.__defaults__ and not x.__kwdefaults__)
        if durable and not (regular or declared or inspect.isbuiltin(x) and
                            isinstance(getattr(x,"__self__",None),(type(None),types.ModuleType))):
            raise ValueError("durable callback needs explicit pin and detached config")
        return ["callback", _name(x if hasattr(x,"__qualname__") else type(x)),
                "symbol" if regular else "declared" if declared else "opaque"]
    if is_dataclass(x):
        return ["record", _name(type(x)),enc({f.name:getattr(x,f.name) for f in fields(x)
                        if not f.name.startswith("_")})]
    raise TypeError(f"unsupported declaration {_name(type(x))}; provide explicit plain settings")


def fingerprint(settings):
    return hashlib.sha256(("ratchetworks-sdk/1\0"+dump(encode(settings))).encode()).hexdigest()


@dataclass(frozen=True,slots=True)
class Pin:
    implementation: typing.Callable
    revision: str
    settings: str
    symbol: str

    def __call__(self,*args,**kwargs):
        return self.implementation(*args,**kwargs)


def pin(fn, *, revision, config):
    """Explicit assertion by trusted code. Never serialize Python closures."""
    if not callable(fn) or type(revision) is not str or not revision.strip():
        raise ValueError("callable and revision required")
    if not config and (not inspect.isfunction(fn) or fn.__closure__ or
                       fn.__defaults__ or fn.__kwdefaults__):
        raise ValueError("captured settings need a nonempty declaration")
    return Pin(fn,revision,dump(encode(config,durable=True)),
               _name(fn if hasattr(fn,"__qualname__") else type(fn)))
