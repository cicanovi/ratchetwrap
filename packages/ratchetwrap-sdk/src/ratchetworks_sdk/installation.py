"""Local Linux offline capsule profile. No dependency resolver, provider or daemon.

A separately authorized deployment provides the runtime and policy file.
Bootstrap executes as the archive entry point from identical SDK wheel bytes.
"""
from pathlib import Path
import fcntl
import hashlib
import io
import json
import os
import platform
import shutil
import stat
import sys
import tarfile
import tempfile
import traceback
from zipfile import ZipFile, ZIP_DEFLATED, ZipInfo


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def private(path):
    path.mkdir(mode=0o700, exist_ok=True)
    st = path.lstat()
    check(stat.S_ISDIR(st.st_mode) and not st.st_mode & 0o077 and st.st_uid == os.getuid(),
          f"need a real private directory owned by current user: {path}")


def assemble(z, home, folder, final, spec):
    """Construct an exact installation or compare every file of an existing one."""
    new = home != final
    allowed = set()

    def place(name, data):
        path = home / name
        check(path.is_relative_to(home) and ".." not in path.parts and path.relative_to(home).as_posix()==name and name not in allowed, "bad member")
        allowed.add(name)
        if new:
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as f:
                f.write(data)
            path.chmod(0o400)
        else:
            check(path.resolve() == path and path.stat().st_nlink == 1 and path.read_bytes() == data,
                  "changed release file " + name)

    manifest=json.loads(z.read("app/closure.json"))
    check(set(manifest["files"])|{"app/closure.json"}==set(z.namelist()),"unsealed member")
    for name in z.namelist():
        if name!="app/closure.json":
            check(sha(z.read(name))==manifest["files"][name],"changed "+name)
        if name not in ("__main__.py","python.tar.xz"):
            place(name,z.read(name))
    index=json.loads(z.read(spec["inventory"])) if spec["inventory"] else {"parts":[], "files":{}}
    for part in index["parts"]:
        name=part["filename"]
        check(name and Path(name).name==name,"unsafe archive name")
        options = [folder / name, *sorted(folder.glob("*.zip"))]
        p = next((x for x in options if not x.is_symlink() and x.is_file() and
                  x.stat().st_size == part["bytes"] and sha(x.read_bytes()) == part["sha256"]), None)
        if p is None and not new:
            for member, rec in index["files"].items():
                if rec["part"] == part["filename"]:
                    data = (home / member).read_bytes()
                    check(sha(data) == rec["sha256"], "changed baseline " + member)
                    place(member, data)
            continue
        check(p and p.is_file() and p.stat().st_size == part["bytes"], "missing or wrong size " + name)
        raw = p.read_bytes()
        check(sha(raw) == part["sha256"], "invalid input part " + name)
        with ZipFile(io.BytesIO(raw)) as src:
            for member in src.namelist():
                rec = index["files"][member]
                data = src.read(member)
                check(rec["part"] == part["filename"] and len(data) == rec["bytes"]
                      and sha(data) == rec["sha256"], member)
                place(member, data)
    check(set(index["files"]) <= allowed, "incomplete inputs")
    py = Path(sys.executable).resolve()
    place("environment/pyvenv.cfg", f"home = {py.parent}\ninclude-system-site-packages = false\n".encode())
    prefix = "environment/lib/python3.12/site-packages/"
    runtime = json.loads(z.read("runtime.json"))
    payload = z.read("python.tar.xz")
    check(sha(payload) == runtime["payload"], "wrong runtime")
    files = runtime["files"]
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r|xz") as tar:
        for ent in tar:
            size, identity = files.pop(ent.name)
            check(ent.isreg() and ent.size == size, "bad dependency")
            data = tar.extractfile(ent).read()
            check(sha(data) == identity, ent.name)
            key, rest = ent.name.split("/", 1)
            place({"deps":prefix,"native":"native/"}[key] + rest, data)
    check(not files, "incomplete runtime")
    place(prefix + "00_local.pth", ("import sys; sys.path[:0]=" +
          ascii([str(final / x) for x in ("native", "vendor", "app")]) + "\n").encode())
    binary = "environment/bin/python"
    if new:
        (home / binary).parent.mkdir()
        (home / binary).symlink_to(py)
    check((home / binary).is_symlink() and (home / binary).resolve() == py, "interpreter changed")
    allowed.add(binary)
    actual = {p.relative_to(home).as_posix() for p in home.rglob("*") if p.is_symlink() or not p.is_dir()}
    check(allowed == actual, "unregistered files in sealed installation")


def main():
    os.umask(0o077)
    check(sys.version_info[:2] == (3,12) and sys.implementation.name == "cpython"
          and sys.platform == "linux" and platform.machine() == "x86_64", "need Linux x86_64 CPython 3.12")
    check(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "use -I -B")
    package = Path(sys.argv[0]).resolve()
    folder = package.parent
    with ZipFile(package) as bundle:
        spec = json.loads(bundle.read("capsule.json"))
    workspace = folder / spec["workspace"]
    check(workspace.parent==folder and workspace.name not in ("", ".", ".."),"workspace name")
    private(workspace)
    check(shutil.disk_usage(workspace).free > 512*(1<<20), "need at least 512 MiB free")
    data = package.read_bytes()
    identity = sha(data)
    final = workspace / ("build-" + identity[:16])
    with (workspace / "setup.lock").open("a") as lock, ZipFile(io.BytesIO(data)) as z:
        fcntl.flock(lock, fcntl.LOCK_EX)
        check(len(z.namelist()) == len(set(z.namelist())) and z.testzip() is None, "damaged release")
        if final.exists():
            private(final)
            assemble(z, final, folder, final, spec)
        else:
            with tempfile.TemporaryDirectory(dir=workspace) as tmp:
                home = Path(tmp) / "install"
                home.mkdir()
                assemble(z, home, folder, final, spec)
                home.rename(final)
    print("Verified offline installation", identity, flush=True)
    python = str(final / "environment/bin/python")
    env = dict(PATH=str(Path(python).parent)+":/usr/local/bin:/usr/bin:/bin", HOME=str(workspace),
               LC_ALL="C.UTF-8", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1", PYTHONDONTWRITEBYTECODE="1", PIP_NO_INDEX="1")
    prefix=spec["namespace"]
    for name in spec["settings"]:
        if prefix+name in os.environ:
            env[prefix+name]=os.environ[prefix+name]
    env.update({prefix+"XDG":os.environ.get("XDG_RUNTIME_DIR",""),prefix+"ID":identity,prefix+"ZIP":str(package)})
    # The caller must supply the separately trusted digest, even if the permit sits beside this ZIP.
    if prefix+"PERMIT" in env:
        check(sha(Path(env[prefix+"PERMIT"]).read_bytes())==env[prefix+"PERMIT_SHA256"], "permit mismatch")
    os.execve(python, [python,"-I","-B","-u",str(final/"app"/spec["entry"]),*sys.argv[1:]],env)


def capsule(destination, *, source, wheels, runtime, material, namespace, workspace,
            entry="main.py", inventory=None, settings=(), overlay=(), references=()):
    """Reproducible build from explicit application inputs. Wheels never get rebuilt."""
    import re
    check(re.fullmatch(r"[A-Z][A-Z0-9]*_",namespace) and
          all(re.fullmatch(r"[A-Z][A-Z0-9_]*",key) for key in settings),"environment namespace")
    check(Path(entry).name==entry and Path(workspace).name==workspace,"deployment name")
    data={}
    def add(name, raw):
        path=Path(name)
        check(name and path.as_posix()==name and not path.is_absolute() and ".." not in path.parts
              and name not in data, "duplicate or invalid payload")
        data[name]=raw
    for root, prefix in [(source,""),*overlay]:
        for f in sorted(root.rglob("*")):
            check(not f.is_symlink(),"application symlink")
            if f.is_file() and "__pycache__" not in f.parts:
                add(prefix+f.relative_to(root).as_posix(), f.read_bytes())
    for name, raw in material.items():
        add(name,raw)
    for wheel,expected in wheels:
        raw=wheel.read_bytes()
        check(sha(raw)==expected,"unreviewed distribution")
        with ZipFile(io.BytesIO(raw)) as library:
            for name in library.namelist():
                add("vendor/"+name,library.read(name))
    for name,raw in runtime.items():
        add(name,raw)
    add("__main__.py",data["vendor/ratchetworks_sdk/installation.py"])
    check("app/"+entry in data and (inventory is None or inventory in data),"incomplete profile")
    spec=dict(namespace=namespace,workspace=workspace,entry=entry,settings=settings,inventory=inventory)
    add("capsule.json",json.dumps(spec,sort_keys=True).encode())
    closure=dict(reference=references,files={n:sha(data[n]) for n in sorted(data)})
    add("app/closure.json",json.dumps(closure,sort_keys=True,indent=1).encode())
    with ZipFile(destination,"x") as archive:
        for name in sorted(data):
            archive.writestr(ZipInfo(name,(2026,12,26,0,0,0)),data[name],compress_type=ZIP_DEFLATED)
    with ZipFile(destination) as archive:
        check(not archive.testzip() and all(archive.read(n)==raw for n,raw in data.items()),"archive changed")
    return sha(destination.read_bytes())



def from_archive(destination, pinned, *, runtime, material=(), **spec):
    """Assemble from a reviewed payload without expanding it on the filesystem.

    Reuse capsule's file checks and inventory. Select roles explicitly. Digest,
    required roles and allowed application paths come from the trusted builder,
    never the supplied archive. This does not approve or install a release.
    """
    path,expected=pinned
    payload=Path(path).read_bytes()
    check(sha(payload)==expected, "unreviewed payload")
    from collections import Counter

    def selected(stream):
        result = []
        while True:
            try:
                name = next(stream)
            except StopIteration:
                return tuple(result)
            check(type(name) is str and name, "duplicate or invalid input role")
            result.append(name)

    first = iter(runtime)
    check(first is not material, "shared input iterator")
    second = iter(material)
    check(first is not second, "shared input iterator")
    runtime, material = selected(first), selected(second)
    names = runtime + material
    check(len(names) == len(set(names)), "duplicate or invalid input role")
    with ZipFile(io.BytesIO(payload)) as source:
        members = Counter(source.namelist())
        check(all(members[n] == 1 for n in names), "missing or ambiguous input")
        return capsule(destination,runtime={n:source.read(n) for n in runtime},
                       material={n:source.read(n) for n in material},**spec)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        with tempfile.NamedTemporaryFile(dir=Path.cwd(), prefix="Preflight-", suffix=".zip", delete=False) as tmp:
            with ZipFile(tmp,"w",ZIP_DEFLATED) as z:
                z.writestr("PRECHECK-FAILED.txt",traceback.format_exc())
        print("Setup failure report", tmp.name, file=sys.stderr)
        raise
