"""Small standard-library deployment primitives for a separately confined local worker.

No discovery, remote client, host selection, credentials or grant. Stage this
module only in an approved tool tree. A group exit here never proves release of
the surrounding container. That proof belongs to the outer profile.
"""
from contextlib import contextmanager, suppress
import json
import os
from pathlib import Path
import selectors
import signal
import socket
import stat
import subprocess
import tempfile
import threading
import time
from typing import Any, Literal, TypeAlias
from collections.abc import Callable
Row: TypeAlias = dict[str, Any]
Files: TypeAlias = dict[str, bytes]
Send: TypeAlias = Callable[[list[str], str, dict[str, str]], None]


def snapshot(path, names, maximum, check):
    """One pinned directory, exact single-link regular members, bounded reads."""
    path = Path(path)
    if (path.resolve(strict=True) != path or type(maximum) is not int or maximum<=0
            or not names or len(set(names))!=len(names)):
        raise ValueError("invalid file boundary")
    directory = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        before = os.fstat(directory)
        if set(os.listdir(directory))!=set(names):
            raise ValueError("unexpected entries")
        result = {}
        for name in names:
            fd = os.open(name,os.O_PATH|os.O_NOFOLLOW,dir_fd=directory)
            try:
                info = os.fstat(fd)
                if not (stat.S_ISREG(info.st_mode) and info.st_nlink==1 and 0 < info.st_size <= maximum):
                    raise ValueError("unsafe entry")
                with open(f"/proc/self/fd/{fd}","rb") as source:
                    raw=source.read(maximum+1)
                if len(raw)!=info.st_size or info.st_ctime_ns!=os.fstat(fd).st_ctime_ns:
                    raise ValueError("changed member")
                result[name]=check(raw)
            finally:
                os.close(fd)
        if before.st_ctime_ns!=os.fstat(directory).st_ctime_ns or not os.path.samestat(before,path.lstat()):
            raise ValueError("changed directory")
        return result
    finally:
        os.close(directory)


@contextmanager
def listener(server, handle, *, capacity=12):
    """Serve an already bound private Unix or literal loopback socket for one scope."""
    address=server.getsockname()
    if (server.family==socket.AF_INET and address[0]=="127.0.0.1"):
        pass
    elif server.family==socket.AF_UNIX and isinstance(address,str) and Path(address).is_absolute():
        parent=Path(address).parent
        st=parent.lstat()
        if parent.resolve()!=parent or st.st_uid!=os.getuid() or st.st_mode & 0o077:
            raise ValueError("not a private local endpoint")
    else:
        raise ValueError("unsupported endpoint")
    if type(capacity) is not int or not 1<=capacity<=128:
        raise ValueError("bounded local service required")
    server.listen(capacity)
    server.settimeout(.25)
    stopping=threading.Event()
    lock=threading.Lock()
    workers={}
    failure=[]
    def dispatch(client):
        try:
            with client:
                handle(client)
        except OSError:
            pass
        except Exception as exc:
            failure.append(type(exc).__name__)
            stopping.set()
        finally:
            with lock:
                workers.pop(client)
    def serve():
        try:
            while not stopping.is_set():
                try:
                    client,_=server.accept()
                except socket.timeout:
                    continue
                with lock:
                    if len(workers)>=capacity:
                        client.close()
                        continue
                    worker=threading.Thread(target=dispatch,args=(client,),daemon=True)
                    workers[client]=worker
                    worker.start()
        except Exception as exc:
            failure.append(type(exc).__name__)
            stopping.set()
    acceptor=threading.Thread(target=serve,daemon=True)
    acceptor.start()
    try:
        yield
    finally:
        stopping.set()
        acceptor.join(2)
        with lock:
            pending=list(workers.items())
        for client,_ in pending:
            with suppress(OSError):
                client.shutdown(socket.SHUT_RDWR)
        deadline=time.monotonic()+5
        for _,worker in pending:
            worker.join(max(0,deadline-time.monotonic()))
        if failure or acceptor.is_alive() or any(w.is_alive() for _,w in pending):
            raise RuntimeError("unconfirmed local service termination")


@contextmanager
def scoped_socket(name, handler):
    if type(name) is not str or name in ("", ".", "..") or Path(name).name!=name or "\x00" in name:
        raise ValueError("require a single socket name")
    with tempfile.TemporaryDirectory(dir="/tmp") as directory, socket.socket(socket.AF_UNIX) as server:
        endpoint=Path(directory)/name
        server.bind(str(endpoint))
        endpoint.chmod(0o600)
        with listener(server,handler):
            yield endpoint.parent


@contextmanager
def session(argv, *, stdin, stderr, env=None, cwd=None):
    """Bounded process-group cleanup for an approved local session inside its outer custodian."""
    with subprocess.Popen(argv, stdin=stdin, stdout=subprocess.PIPE, stderr=stderr,
                          start_new_session=True, env=env, cwd=cwd) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid,signal.SIGTERM)
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(3)
            with suppress(ProcessLookupError):
                os.killpg(proc.pid,signal.SIGKILL)
            proc.wait(timeout=3)


def feed(argv, data, observe, *, env, cwd):
    with tempfile.TemporaryFile() as stream:
        stream.write(data)
        stream.seek(0)
        with session(argv,stdin=stream,stderr=subprocess.PIPE,env=env,cwd=cwd) as proc:
            return observe(proc)


def exchange(argv, stages, timeout):
    """Send explicit bounded JSON-line requests and wait for their matching integer replies."""
    if not 0<timeout or not stages:
        raise ValueError("bounded operation required")
    deadline=time.monotonic()+timeout
    pending=bytearray()
    with session(argv,stdin=subprocess.PIPE,stderr=subprocess.DEVNULL) as proc, selectors.DefaultSelector() as watcher:
        watcher.register(proc.stdout,selectors.EVENT_READ)
        os.set_blocking(proc.stdout.fileno(),False)
        for expected, batch in stages:
            request=b''.join(json.dumps(m,allow_nan=False).encode()+b'\n' for m in batch)
            if type(expected) is not int or not 0<len(request)<=4096:
                raise ValueError("invalid request")
            if not __import__('select').select([], [proc.stdin], [], max(0,deadline-time.monotonic()))[1]:
                raise TimeoutError("write unavailable")
            proc.stdin.write(request)
            proc.stdin.flush()
            reply=None
            while reply is None or pending.strip():
                if time.monotonic()>=deadline:
                    raise TimeoutError("response unavailable")
                if b'\n' not in pending:
                    if not watcher.select(max(0,deadline-time.monotonic())):
                        raise TimeoutError("response timeout")
                    chunk=os.read(proc.stdout.fileno(),65536)
                    if not chunk or len(pending)+len(chunk)>256*1024:
                        raise ValueError("missing or oversized frame")
                    pending.extend(chunk)
                    continue
                line,_,pending=pending.partition(b'\n')
                if len(line)>65536:
                    raise ValueError("oversized frame")
                msg=json.loads(line,object_pairs_hook=unique)
                if type(msg) is not dict:
                    raise ValueError("invalid record")
                if "id" not in msg:
                    if (type(msg.get("method")) is not str or not msg["method"]
                            or msg.keys()-{"method","params","jsonrpc"}):
                        raise ValueError("unexpected message")
                    continue
                if (reply is not None or type(msg["id"]) is not int or msg["id"]!=expected
                        or "error" in msg or "method" in msg):
                    raise ValueError("unexpected or refused reply")
                reply=msg
        return reply


def unique(pairs):
    if len(dict(pairs))!=len(pairs):
        raise ValueError("duplicate key")
    return dict(pairs)


def _json_copy(value, limit, *, declaration=False):
    """A bounded, owned JSON value. Never coerce object keys, tuples or numbers."""
    import math
    from collections.abc import Mapping
    remaining = limit

    def copy(item, depth):
        nonlocal remaining
        remaining -= 1
        if remaining < 0 or depth > 64:
            raise ValueError("reply size or depth")
        if type(item) is dict or declaration and isinstance(item, Mapping):
            result = {}
            for key, child in item.items():
                if type(key) is not str or key in result:
                    raise ValueError("invalid or duplicate key")
                remaining -= len(key.encode())
                result[key] = copy(child, depth + 1)
            return result
        if type(item) is list:
            return [copy(v, depth + 1) for v in item]
        if type(item) is str:
            remaining -= len(item.encode()) - 1
            if remaining < 0:
                raise ValueError("character bounds")
        elif type(item) is float:
            if not math.isfinite(item):
                raise ValueError("unexpected reply type")
        elif item is not None and type(item) not in (int, bool):
            raise ValueError("unexpected reply type")
        return item

    result = copy(value, 0)
    if len(json.dumps(result, allow_nan=False, ensure_ascii=False, separators=(",", ":")).encode()) > limit:
        raise ValueError("reply size or depth")
    return result


def _declaration(schema):
    """Validate all declarations, including absent and nullable branches, before handling any data."""
    import re
    keys = {"string": {"minLength", "maxLength", "pattern", "enum"}, "integer": {"minimum", "maximum"},
            "number": {"minimum", "maximum"}, "boolean": set(), "array": {"minItems", "maxItems", "items"},
            "object": {"required", "properties", "additionalProperties"}}

    def check(spec):
        if type(spec) is not dict or type(spec.get("description", "")) is not str:
            raise ValueError("unsupported declaration")
        shape = spec.get("type")
        nullable = type(shape) is list
        if nullable:
            if len(shape) != 2 or shape[1] != "null":
                raise ValueError("unsupported declaration")
            shape = shape[0]
        if type(shape) is not str or shape not in keys or spec.keys() - keys[shape] - {"type", "description"}:
            raise ValueError("unsupported declaration")
        if "enum" in spec:
            choices = spec["enum"]
            if type(choices) is not list or not choices or nullable != (choices[-1] is None):
                raise ValueError("unsupported declaration")
            words = choices[:-1] if nullable else choices
            if not words or not all(type(v) is str and v for v in words) or len(set(words)) != len(words):
                raise ValueError("unsupported declaration")
        if shape == "object":
            fields, required = spec.get("properties"), spec.get("required")
            if (spec.get("additionalProperties") is not False or type(fields) is not dict
                    or len(fields) > 128 or not all(fields) or type(required) is not list
                    or not all(type(k) is str and k in fields for k in required) or len(set(required)) != len(required)):
                raise ValueError("expected exact field set")
            for field in fields.values():
                check(field)
        if shape == "array":
            check(spec.get("items"))
        if "pattern" in spec:
            if type(spec["pattern"]) is not str:
                raise ValueError("unsupported declaration")
            try:
                re.compile(spec["pattern"])
            except re.error as exc:
                raise ValueError("unsupported declaration") from exc
        for lo, hi in (("minimum", "maximum"), ("minItems", "maxItems"), ("minLength", "maxLength")):
            for bound in (lo, hi):
                if bound in spec:
                    n = spec[bound]
                    if type(n) is not int and not (shape == "number" and type(n) is float) or lo != "minimum" and n < 0:
                        raise ValueError("unsupported declaration")
            if lo in spec and hi in spec and spec[lo] > spec[hi]:
                raise ValueError("unsupported declaration")

    owned = _json_copy(schema, 1 << 20, declaration=True)
    check(owned)
    return owned


def validate(value, schema, *, limit=65536):
    """Exact closed declarations. Optional keys and nullable values are independent."""
    import re
    if type(limit) is not int or limit <= 0:
        raise ValueError("invalid reply limit")
    spec = _declaration(schema)
    expected = {"string": str, "integer": int, "boolean": bool, "object": dict, "array": list, "number": float}

    def verify(data, part):
        shape = part["type"]
        if type(shape) is list:
            if data is None:
                return
            shape = shape[0]
        if type(data) is not expected[shape]:
            raise ValueError("unexpected reply type")
        if "enum" in part and data not in part["enum"]:
            raise ValueError("undisclosed choice")
        if shape == "object":
            fields = part["properties"]
            if not set(part["required"]) <= data.keys() <= fields.keys():
                raise ValueError("expected exact field set")
            for key, child in data.items():
                verify(child, fields[key])
        if shape == "array":
            if not part.get("minItems", 0) <= len(data) <= part.get("maxItems", 128):
                raise ValueError("array bounds")
            for child in data:
                verify(child, part["items"])
        if shape == "string":
            if not part.get("minLength", 0) <= len(data) <= part.get("maxLength", limit):
                raise ValueError("character bounds")
            if "pattern" in part and not re.fullmatch(part["pattern"], data):
                raise ValueError("unmatched pattern")
        if shape in ("integer", "number") and not part.get("minimum", data) <= data <= part.get("maximum", data):
            raise ValueError(shape + " bounds")

    verify(_json_copy(value, limit), spec)


def progress(proc, event, announce, *, stall, limit, diagnostic=8192):
    """Drain both streams. A unique identified transition renews only inactivity."""
    if not 0<stall<float("inf") or not 0<diagnostic<=limit:
        raise ValueError("explicit finite limits required")
    last,total,seen,partial,tail=time.monotonic(),0,set(),b"",b""
    with selectors.DefaultSelector() as sel:
        for stream in (proc.stdout,proc.stderr):
            sel.register(stream,selectors.EVENT_READ)
        while sel.get_map() or proc.poll() is None:
            if time.monotonic()-last>=stall:
                raise TimeoutError("no new declared progress")
            for key,_ in sel.select(min(stall,.5)):
                data=os.read(key.fd,65536)
                if not data:
                    sel.unregister(key.fd)
                    continue
                total+=len(data)
                if total>limit:
                    raise ValueError("worker stream limit")
                if key.fileobj is proc.stderr:
                    tail=(tail+data)[-diagnostic:]
                    continue
                *lines,partial=(partial+data).split(b"\n")
                for line in lines:
                    if line.strip():
                        marker=event(json.loads(line,object_pairs_hook=unique))
                        if marker is not None and marker not in seen:
                            seen.add(marker)
                            announce(len(seen))
                            last=time.monotonic()
    if partial.strip():
        raise ValueError("partial last message")
    return tail


def relay(left,right,*,idle=60):
    """Bounded relay on two already authorized sockets, one endpoint local."""
    import select
    if not 0<idle<float("inf") or all(s.family!=socket.AF_UNIX for s in (left,right)):
        raise ValueError("local stream required")
    pair=left,right
    for stream in pair:
        stream.settimeout(idle)
    while True:
        ready,_,_=select.select(pair,[],[],idle)
        if not ready:return
        for src in ready:
            data=src.recv(65536)
            if not data:return
            (right if src is left else left).sendall(data)


def accompany(argv, handle, *, port, capacity):
    """Scope an explicit local listener to an approved guest process."""
    if type(port) is not int or not 1024<=port<=65535:
        raise ValueError("unprivileged port required")
    with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        server.bind(("127.0.0.1",port))
        with listener(server,handle,capacity=capacity):
            proc=subprocess.Popen(argv)
            try:
                return proc.wait()
            except KeyboardInterrupt:
                proc.send_signal(signal.SIGINT)
                try:
                    return proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    return proc.wait(timeout=5)


def private_endpoint(path,ready,handler,*,capacity):
    """Foreground local-only service. Must be an owner-controlled private directory."""
    os.umask(0o077)
    path=Path(path).absolute()
    ready=Path(ready).absolute()
    path.parent.mkdir(parents=True,exist_ok=True)
    if (path.parent.resolve()!=path.parent or path.parent.stat().st_uid!=os.getuid()
            or path.parent.stat().st_mode & 0o077 or ready.parent!=path.parent):
        raise ValueError("private socket scope required")
    def stopping(*args):
        raise KeyboardInterrupt
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as server:
        server.bind(str(path))
        marked=False
        old={sig:signal.signal(sig,stopping) for sig in (signal.SIGINT,signal.SIGTERM)}
        try:
            path.chmod(0o600)
            with listener(server,handler,capacity=capacity):
                with ready.open('x') as f:
                    marked=True
                    f.write("ready\n")
                while True:signal.pause()
        except KeyboardInterrupt:
            pass
        finally:
            for sig,previous in old.items():signal.signal(sig,previous)
            if marked:ready.unlink(missing_ok=True)
            path.unlink(missing_ok=True)


def _names(names):
    if (not names or len(set(names))!=len(names) or any(type(n) is not str or
            not n or Path(n).name!=n or n in ('.','..') or '\x00' in n for n in names)):
        raise ValueError("expected distinct direct members")


def stage(source, destination, names, maximum, check):
    """Seed a new candidate once. Never reuse a partly populated output."""
    _names(names)
    members=snapshot(source,names,maximum,check)
    destination=Path(destination)
    if destination.resolve()!=destination:
        raise ValueError("indirect destination")
    destination.mkdir(mode=0o700)
    for name,data in members.items():
        with (destination/name).open('xb') as f:
            f.write(data)
    if snapshot(destination,names,maximum,check)!=members:
        raise ValueError("staged data changed")


def update(root, names, payload, check):
    """Decode a complete contribution before changing any direct regular file."""
    import base64
    _names(names)
    if type(payload) is not dict or set(payload)!=set(names):
        raise ValueError("unexpected contribution")
    values={n:check(base64.b64decode(payload[n],validate=True)) for n in names}
    directory=os.open(root,os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        for n,value in values.items():
            fd=os.open(n,os.O_WRONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=directory)
            with os.fdopen(fd,'wb') as dest:
                st=os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1:
                    raise ValueError('unsafe output')
                dest.truncate(0)
                dest.write(value)
    finally:
        os.close(directory)


def contribution(files, *, unchanged=None):
    import base64
    if unchanged is not None and files!=unchanged:
        raise ValueError("read-only member changed")
    return {k:base64.b64encode(v).decode('ascii') for k,v in files.items()}


def respond(task, *, maximum, source=None, output=None):
    """One bounded JSON object over an already connected local pipe. No routing."""
    import sys
    if type(maximum) is not int or maximum<=0:
        raise ValueError("input bound")
    data=(sys.stdin.buffer if source is None else source).read(maximum+1)
    if len(data)>maximum:
        raise ValueError("input limit exceeded")
    value=json.loads(data or b'{}',object_pairs_hook=unique,parse_constant=_invalid)
    if type(value) is not dict:
        raise ValueError("object required")
    print(json.dumps(task(value),separators=(',',':'),allow_nan=False),file=output)


def _invalid(token):
    raise ValueError('non-finite literal')


def checked_reply(directory, schema, produce, *, limit):
    """Read the producer's designated result, never a pre-existing sidecar or stdout."""
    if type(limit) is not int or limit<=0:
        raise ValueError("invalid reply limit")
    with tempfile.TemporaryDirectory(dir=directory) as private:
        root=Path(private)
        spec,result=root/'schema.json',root/'message.json'
        raw=json.dumps(_declaration(schema),allow_nan=False)
        spec.write_text(raw)
        produce(spec,result)
        data=snapshot(root,(spec.name,result.name),max(limit,len(raw)),lambda x:x)
        if len(data[result.name])>limit or data[spec.name]!=raw.encode():
            raise ValueError('unexpected reply or schema')
        answer=json.loads(data[result.name].decode('utf8'),object_pairs_hook=unique,parse_constant=_invalid)
        validate(answer,json.loads(raw),limit=limit)
        return answer


def serve(prepare, task, *, maximum, failure):
    """Expose one local role. Map every exception to a non-success code without leaking diagnostics."""
    try:
        prepare()
        respond(task, maximum=maximum)
    except Exception as exc:
        try:
            code=failure(exc)
            if type(code) is not int or not 1<=code<=125:
                code=1
        except Exception:
            code=1
        raise SystemExit(code) from None


def requiring(issue: str):
    """A check that raises in the caller's own words. This module has none."""
    if type(issue) is not str or not issue:
        raise ValueError("name the refusal")
    def check(ok, message=issue):
        if not ok:
            raise ValueError(message)
    return check


def stdin_command(observe, *, directory):
    """``send(command, prompt, env)``: the prompt goes in on standard input, never on the command line."""
    def send(command, prompt, env):
        feed(command, prompt.encode(), observe, env=env, cwd=directory())
    return send


def structured(run, command, state, binary, query, env, *, port=None, limit):
    """One run whose answer is a file checked against the query's schema, never standard output."""
    def produce(schema, result):
        run(command(binary, query, schema, result, port), query["prompt"], env)
    return checked_reply(state, query["schema"], produce, limit=limit)


def program(file: str, *args: str, python: str | None = None,
            entry_mode: Literal["guarded", "call_main"] = "guarded") -> list[str]:
    """The reviewed start mode is part of the staged command."""
    import sys
    path = Path(file)
    if (not path.is_absolute() or path.suffix != ".py" or ".." in path.parts
            or str(path) != file or path.name == "ratchetworks_guest.py"
            or type(entry_mode) is not str or entry_mode not in ("guarded", "call_main")):
        raise ValueError("an absolute staged Python file and explicit entry mode are required")
    return [python or sys.executable, "-I", "-S", "-B", str(path.with_name("ratchetworks_guest.py")),
            entry_mode, str(path), *args]


def start(argv):
    """Run exactly one staged entry, preserving the requested script's argument vector."""
    import runpy
    import sys
    if len(argv) < 2 or argv[0] not in ("guarded", "call_main"):
        raise SystemExit("name the entry mode and file to start")
    mode, file, *args = argv
    path = Path(file)
    if (not path.is_absolute() or path.resolve(strict=True) != path or path.suffix != ".py" or not path.is_file()
            or path.name == "ratchetworks_guest.py" or path.stat().st_nlink != 1):
        raise SystemExit("an absolute, unlinked file is required")
    sys.path.insert(0, str(path.parent))
    sys.argv = [str(path), *args]
    if mode == "guarded":
        runpy.run_path(str(path), run_name="__main__")
    else:
        entry = runpy.run_path(str(path), run_name="__staged__").get("main")
        if not callable(entry):
            raise SystemExit("expected a callable main")
        entry()


def endpoint(handler, *, capacity, notice):
    """A ``main`` for one foreground service on a private Unix socket. The handler decides every destination."""
    def main():
        import argparse
        import sys
        parser = argparse.ArgumentParser()
        parser.add_argument("--socket", required=True)
        parser.add_argument("--ready", required=True)
        args = parser.parse_args()
        print(notice, flush=True, file=sys.stderr)
        private_endpoint(args.socket, args.ready, handler, capacity=capacity)
    return main


def forward(endpoint, *, port, capacity, refusal, usage):
    """A ``main`` that runs one command beside a loopback listener relayed to one Unix socket."""
    def tunnel(client):
        with client:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as outside:
                    outside.connect(endpoint)
                    relay(client, outside)
            except OSError:
                with suppress(OSError):
                    client.sendall(refusal)
    def main():
        import sys
        if len(sys.argv) < 3 or sys.argv[1] != "--":
            raise SystemExit(usage)
        sys.exit(accompany(sys.argv[2:], tunnel, port=port, capacity=capacity))
    return main


class Edits:
    """A one-turn worker over a read-only seed and a writable copy of a closed set of text files."""

    def __init__(self, names, maximum, *, paths, home, modes, proxy, unsupported, request, connect, serve, probe):
        _names(names)
        if len(set(modes)) != 4 or any(type(n) is not int or n <= 0 for n in (maximum, request)):
            raise ValueError("four distinct modes and positive limits are required")
        self.names, self.maximum, self.paths, self.home, self.modes = tuple(names), maximum, paths, home, modes
        self.proxy, self.unsupported, self.request = proxy, unsupported, request
        self.connect, self.serve, self.probe = connect, serve, probe

    def _check(self, data):
        if not 0 < len(data) <= self.maximum or b"\0" in data:
            raise ValueError("expected bounded text")
        data.decode("utf-8")
        return data

    def snapshot(self, path):
        return snapshot(path, self.names, self.maximum, self._check)

    def prepare(self, mode):
        scripted, check, connecting, _ = self.modes
        seed, candidate, state, login, broker = self.paths()
        variable, folder, _ = self.home
        if mode not in (scripted, check, connecting):
            raise ValueError("this mode cannot be requested")
        if mode != connecting and (os.path.lexists(login) or os.path.lexists(broker)):
            raise ValueError("private material without a connected request")
        os.umask(0o077)
        state.mkdir(mode=0o700)
        (state/folder).mkdir(mode=0o700)
        os.environ.update({"HOME": str(state), variable: str(state/folder)})
        stage(seed, candidate, self.names, self.maximum, self._check)
        os.chdir(candidate)
        if mode == connecting:
            self.connect()

    def apply(self, mode, query):
        scripted, check, _, connected = self.modes
        seed, candidate, state, login, broker = self.paths()
        _, folder, name = self.home
        if mode == check:
            if query != {}:
                raise ValueError("a self-check takes no request")
            return self.probe()
        frozen = None
        if mode == connected:
            if not (Path.cwd() == candidate and broker.is_socket() and login.is_file() and (state/folder/name).is_file()
                    and os.environ.get("HTTPS_PROXY") == self.proxy):
                raise ValueError("connected work needs the prepared layout")
            result = self.serve(query)
            if result["status"] == "quota":
                return result
            if query["mode"] == "read":
                frozen = self.snapshot(seed)
        elif mode == scripted and set(query) in ({"scripts"}, {"scripts", "answer"}):
            update(candidate, self.names, query["scripts"], self._check)
            result = {"status": "ok", "answer": query.get("answer", {}), "quota": {}}
        else:
            raise ValueError("unexpected request")
        result["scripts"] = contribution(self.snapshot(candidate), unchanged=frozen)
        return result

    def failure(self, error):
        if isinstance(error, TimeoutError):
            return 117
        if isinstance(error, RuntimeError):
            return 114 if self.unsupported in str(error) else 115
        return 116 if isinstance(error, (KeyError, IndexError, ValueError, TypeError)) else 118

    def main(self):
        import sys
        def prepare():
            mode, = sys.argv[1:]
            if mode != self.modes[3]:
                self.prepare(mode)
        serve(prepare, lambda query: self.apply(sys.argv[1], query), maximum=self.request, failure=self.failure)


if __name__ == "__main__":
    from sys import argv as _argv
    start(_argv[1:])
