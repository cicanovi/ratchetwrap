"""Single-entry staged work. No scheduling, grant, effect classification or retry.

Each method consumes a different finality contract. A local command can publish
a closed tree. A framed worker can publish only named, bounded, decoded members.
A mounted request can return one decoded reply and has no public output tree.
The caller supplies the existing supervised boundary; success there must require
actual closure. The caller still owns native settlement and independent review.
"""
from dataclasses import dataclass, field
import io
from pathlib import Path
import struct
import tempfile
import time
import zlib

from .checks import decode
from .frames import FrameSet, relative, put
from .material import Artifacts, Inventory, checked, destination, digest, read, plain
from .mounted import WorkerFailed
from .supervision import resolve, file_digest


def _segment(name):
    if len(relative(name).parts)!=1:
        raise ValueError("expected a single staging directory")
    return name


def _require(ok,message):
    if not ok:
        raise ValueError(message)


def _inputs(names):
    """Load explicit trusted local paths once without following links."""
    policy=Inventory(tuple(names))
    room=policy.total
    result={}
    for name,path in names.items():
        result[name]=read(path,min(room,policy.member))
        room-=len(result[name])
    return result


def _separate(root,source,tools):
    out=destination(root,source,*tools.values())
    out.mkdir(mode=0o700,parents=True)
    return out


@dataclass(frozen=True, slots=True)
class Facility:
    """Selected material boundary. No implied backend or authority.

    inputs is the subject inventory. For tree work the subject is an approved
    library projection. For frames it is a complete, closed, versioned set,
    staged with a distinct fixed overlay. For replies the caller supplies
    preverified bytes and a separate declared input set. Dynamic tool sets and
    output layouts are explicit at the point of use.
    """
    inputs: Inventory
    artifacts: Artifacts | None = None
    frames: FrameSet | None = None
    source: str = "source"
    tools: str = "tools"
    recipe: str = "recipe.json"
    incomplete: str = "incomplete.json"
    records: object = None
    selection: tuple = ()
    _expected: object = field(init=False,repr=False)
    _artifacts: object = field(init=False,repr=False)

    def __post_init__(self):
        _require(isinstance(self.inputs,Inventory),"subject inventory required")
        _require(self.artifacts is None or isinstance(self.artifacts,Artifacts),"invalid evidence rule")
        _require(self.frames is None or isinstance(self.frames,FrameSet) and self.artifacts is not None,
                 "framed work needs an output contract")
        expected,outputs=self.frames,self.artifacts
        if self.records is not None:
            from .records import _Plan
            _require(isinstance(self.records,_Plan) and outputs is None and expected is None
                     and type(self.selection) is tuple,"one record plan must own result selection")
            expected=self.records.expected(*self.selection)
            outputs=self.records.artifacts
        elif self.selection!=():
            raise ValueError("selection without records")
        object.__setattr__(self,"_expected",expected)
        object.__setattr__(self,"_artifacts",outputs)
        _require(_segment(self.source)!=_segment(self.tools),"overlapping input directories")
        _require(_segment(self.recipe)!=_segment(self.incomplete),"overlapping evidence")
        if isinstance(expected,FrameSet):
            Inventory((self.recipe,self.incomplete,*dict(expected.layout)))
        elif isinstance(expected,Inventory):
            _require(self.recipe in expected.layout and self.incomplete not in expected.layout,"inventory mismatch")

    def _receipt(self,out,outputs,started,facts):
        result=self._artifacts.receipt(outputs,elapsed_seconds=round(time.monotonic()-started,4),**facts)
        self._artifacts.inspect(out,result)
        return result

    @staticmethod
    def value(tools,*,pins,command,limit,launch=None,mounted=None,stop=None):
        """Independent no-subject value probe under one selected local profile.

        The observation consists of bounded bytes plus the measured direct binary
        when known. No sealed output set or material commitment is synthesized.
        """
        _require(type(limit) is int and 0<limit<=1<<30 and bool(tools) and
                 (launch is None)!=(mounted is None),"one value profile required")
        pins=dict(pins)
        with tempfile.TemporaryDirectory() as tmp:
            home=Path(tmp)
            runner=Inventory.tools(home/"tools",tools,expected=pins)
            if launch is not None:
                log=home/"observed"
                binary,_=launch(command(runner),home,log,stop)
                value=read(log,limit)
            else:
                run,image,role,stall=mounted
                value,_=run(image,role,command(Path("/tools")),{"/tools":runner},
                            stop=stop,stall=stall,limit=limit)
                binary=None
            _require(type(value) is bytes and 0<len(value)<=limit,"invalid observation")
            policy=Inventory(tuple(pins))
            policy.capture(runner,closed=True,expected=pins)
            _require(policy.hashes(_inputs(tools))==pins,"source changed during probe")
            return value,binary

    def direct(self,launch,command,*,log_limit=16<<20):
        """Bind a reviewed direct worker emitting files for the framed receiver."""
        _require(isinstance(self._expected,FrameSet) and type(log_limit) is int
                 and log_limit>0,"framed worker required")
        _require(not {"out","observed"}&{self.source,self.tools},"output overlaps staged input")
        def work(home,stop):
            folder=home/"out"
            log=home/"observed"
            binary,peak=launch(command(home/self.tools,folder),home,log,stop)
            stream=io.BytesIO()
            self._expected.send(folder,stream)
            return stream.getvalue(),read(log,log_limit),binary,peak
        return work

    def reopen(self,folder,receipt,*,prior=None,recipe=None):
        """Verify a current cold inventory against the declared plan, before interpretation."""
        _require(self._expected is not None,"no declared inventory for this occurrence")
        names=(set(self._expected.layout) if isinstance(self._expected,Inventory)
               else {self.recipe,*dict(self._expected.layout)})
        outputs=self._artifacts.inspect(checked(folder),receipt,prior=prior)
        _require(set(outputs)==names,"different output inventory")
        if recipe is not None:
            _require(digest(recipe)==outputs[self.recipe],"different recipe")
        return outputs

    def tree(self,base,out,*,subject,tools,pins,recipe,log,executable,command,launch,
             inspect,expected_outputs=None,stop=None,started=None):
        """Run Direct.launch (or its policy-bound equivalent) on a protected library.

        Only after rechecking selected library, tool bytes, recipe and executable
        is the closed output inventoried and inspected. The independent reader
        must still validate the actual expected set, not trust a producer listing.
        """
        _require(self._artifacts is not None and not isinstance(self._expected,FrameSet),"tree contract required")
        if started is None:
            started=time.monotonic()
        _segment(log)
        if self.records:
            _require(expected_outputs is None,"a record plan already owns this layout")
            inventory=self._expected
        else:
            inventory=Inventory(expected_outputs,optional_empty=self._artifacts.optional_empty)
        _require({self.recipe,log}<=set(inventory.layout),"unbound result inventory")
        Inventory((self.recipe,self.source,*tools))
        _require(log!=self.recipe and type(recipe) is bytes,"invalid tree declarations")
        exe=resolve(executable)
        binary=file_digest(exe)
        base=checked(base)
        tree=self.inputs.project(base)
        _require(self.inputs.digest(tree)==subject,"stale subject")
        payload={**_inputs(tools),self.recipe:recipe}
        expected={**pins,self.recipe:digest(recipe)}
        policy=Inventory(tuple(payload))
        _require(policy.hashes(payload)==expected,"different tools")
        out=_separate(out,base,tools)
        put(out,self.recipe,recipe)
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            home=Path(tmp)
            source=home/self.source
            self.inputs.publish(tree,source)
            with policy.pinned(home,payload,expected=expected):
                argv=[str(exe),*command(home,out)]
                observed,peak=launch(argv,home,out/log,stop,pin=binary)
            _require(observed==binary and file_digest(exe)==binary,"different executable")
            self.inputs.capture(source,closed=True,expected=self.inputs.hashes(tree))
            _require(self.inputs.digest(self.inputs.project(base))==subject,"library changed")
            _require(read(out/self.recipe)==recipe and _inputs(tools).items()<=payload.items(),"input drift")
        outputs=inventory.hashes(inventory.capture(out,closed=True))
        facts=inspect(out,read(out/log,inventory.member),binary)
        _require(type(facts) is dict and not facts.keys()&{"peak_rss_kib","elapsed_seconds"},
                 "independent result observations required")
        return self._receipt(out,outputs,started,dict(facts,peak_rss_kib=peak))

    def stage(self,home,files,*,subject,fixed,tools,pins):
        """Stage a closed overlay. All expected input identities come from the caller."""
        _require(isinstance(self._expected,FrameSet),"frame contract required")
        home=checked(home)
        source=self.inputs.stage_overlay(home/self.source,files,fixed,expected=subject)
        runner=Inventory.tools(home/self.tools,tools,expected=pins)
        self.verify(source,runner,subject=subject,fixed=fixed,pins=pins)
        return source,runner

    def verify(self,source,runner,*,subject,fixed,pins):
        _require(isinstance(self._expected,FrameSet),"frame contract required")
        Inventory(tuple(pins)).capture(runner,closed=True,expected=pins)
        self.inputs.verify_overlay(source,fixed,closed=True,expected=subject)

    def mounted(self,run,image,role,argv,*,stall,limit,refusals=(),rejected=RuntimeError,
                progress=None):
        """Select a mounted frame worker. Map ONLY settled WorkerFailed codes.

        WorkerFailed already requires the mounted profile's release proof.
        Lost supervision, unknown release, cancellation and timeouts propagate.
        """
        _require(isinstance(self._expected,FrameSet),"frame contract required")
        argv=tuple(argv)
        codes=dict(refusals)
        _require(all(type(k) is int and k>0 and type(v) is str and v for k,v in codes.items())
                 and len(codes)==len(refusals),"ambiguous worker refusals")
        def work(home,stop):
            mounts={"/"+key:home/key for key in (self.source,self.tools)}
            kw={} if progress is None else dict(progress=progress)
            try:
                data,log=run(image,role,list(argv),mounts,stop=stop,stall=stall,limit=limit,**kw)
            except WorkerFailed as exc:
                if exc.code in codes:
                    raise rejected(codes[exc.code]) from exc
                raise
            return data,log,None,None
        return work

    def framed(self,src,out,*,subject,tools,pins,fixed,recipe,work,inspect,
               sanitize=None,preserve=(),protect=(),authorize=None,prepare=None,
               evidence=None,rejected=ValueError,invalid="invalid worker output",
               stop=None,started=None):
        """Receive into a new exclusive destination, only after actual worker return.

        prepare derives independent metadata before the launch. inspect verifies
        the sanitized result against it. On decoder refusal retain a bounded
        incomplete observation, never a success receipt. Errors before the
        receive boundary are not translated to evidence of release.
        """
        _require(isinstance(self._expected,FrameSet) and type(recipe) is bytes,"frame contract required")
        if started is None:
            started=time.monotonic()
        src=checked(src)
        files=self.inputs.capture(src,closed=True)
        _require(self.inputs.digest(files)==subject,"stale subject")
        if authorize:
            _require(authorize(files)==files and self.inputs.digest(files)==subject,"unauthorized subject")
        pins=dict(pins)
        extras=dict(evidence or {})
        _require(set(preserve)<=dict(self._expected.layout).keys(),"unknown preserved member")
        _require(not set(extras)&dict(self._artifacts.links).keys(),"ambiguous artifact link")
        _require(not extras.keys()&{"log_sha256","channel_sha256","bytes_received","plan_sha256",
                                    "peak_rss_kib","elapsed_seconds"},"reserved evidence key")
        out=destination(out,*protect)
        out=_separate(out,src,tools)
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            home=Path(tmp)
            overlay=fixed()
            source,runner=self.stage(home,files,subject=subject,fixed=overlay,tools=tools,pins=pins)
            expectation=prepare(source) if prepare else None
            data,log,binary,peak=work(home,stop)
            self.verify(source,runner,subject=subject,fixed=overlay,pins=pins)
            self.inputs.capture(src,closed=True,expected=self.inputs.hashes(files))
            _require(fixed()==overlay and Inventory(tuple(pins)).hashes(_inputs(tools))==pins,
                     "changed fixed inputs")
        facts=dict(extras,channel_sha256=digest(data),log_sha256=digest(log))
        def incomplete():
            partial=dict(facts,bytes_received=len(data),plan_sha256=digest(recipe))
            if self.records:
                self.records.incomplete(out/self.incomplete,partial)
            else:
                put(out,self.incomplete,plain(partial))
        try:
            outputs=self._expected.receive(io.BytesIO(data),out,sanitize=sanitize,preserve_rejected=preserve)
            verified=inspect(out,expectation)
        except (ValueError,struct.error,AttributeError,TypeError,OverflowError,RecursionError,zlib.error):
            incomplete()
            raise rejected(invalid) from None
        if verified is not None:
            incomplete()
            raise rejected(verified)
        put(out,self.recipe,recipe)
        outputs[self.recipe]=digest(recipe)
        facts["peak_rss_kib"]=peak
        return self._receipt(out,outputs,started,facts),log,binary

    def reply(self,run,image,role,argv,*,seed,tools,inputs,request,stall,limit,
              auxiliary=None,extras=None,stop=None):
        """Read-only mounts with an independently decoded, size-bounded JSON reply.

        No broker, credential, or socket is supplied by default. Additional
        deployment-owned mounts, when explicitly selected, may not replace any
        staged directory. They remain subject to the selected MountProfile.
        """
        _require(self._artifacts is None and self._expected is None,"reply-only contract required")
        _require(type(limit) is int and limit>0 and type(request) is bytes and len(request)<=limit,
                 "invalid request")
        _require("inputs" not in (self.source,self.tools),"overlapping reply directories")
        with tempfile.TemporaryDirectory() as tmp:
            home=checked(tmp)
            payloads={self.source:(self.inputs,seed), self.tools:(Inventory(tuple(tools)),_inputs(tools)),
                      "inputs":(Inventory(tuple(inputs)),inputs)}
            pins={k:inv.hashes(payload) for k,(inv,payload) in payloads.items()}
            mounts={"/"+k:inv.stage(home/k,payload,expected=pins[k]) for k,(inv,payload) in payloads.items()}
            from contextlib import nullcontext
            with (auxiliary() if auxiliary else nullcontext()) as resource:
                more=extras(resource) if extras else {}
                _require(type(more) is dict and all(
                    type(alias) is str and alias.startswith("/") and str(relative(alias[1:]))==alias[1:]
                    and not any(Path(alias).is_relative_to(root) for root in mounts) for alias in more),
                    "conflicting mount request")
                raw,_=run(image,role,list(argv),{**mounts,**more},data=request,stop=stop,stall=stall,limit=limit)
            _require(Inventory(tuple(tools)).hashes(_inputs(tools))==pins[self.tools],"changed reply tool")
            for k,(inv,_) in payloads.items():
                inv.capture(home/k,closed=True,expected=pins[k])
            return decode(raw,limit=limit)
