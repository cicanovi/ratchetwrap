"""Optional selection of a local rootless Podman stdout-only operation.

No acquisition. No mounts, credentials, user-provided flags, sockets or host
fallback. Review the engine, image and executable as trusted beforehand.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import asyncio
import json
import os
import pwd
import re

from .operations import _create, _digest, _private, _read, _sha, _wire, Worker
from .local import _spawn, _value


class Unavailable(Exception):
    """Absence of an authenticated local engine context or image."""


def _identifier(value):
    identifier = value.removeprefix('sha256:')
    if not _digest(identifier):
        raise ValueError('expected full local ID')
    return identifier


@dataclass(frozen=True, slots=True)
class Podman(Worker):
    """Image identity and literal argv inside the container; executable is image-bound."""
    image: str = ''
    engine: str = '/usr/bin/podman'

    def __post_init__(self):
        if (self.engine not in ('/usr/bin/podman', '/usr/local/bin/podman')
                or self.file_result is not False or self.release_note is not False or self.executable_sha256 is not None
                or type(self.argv) is not tuple or not self.argv or not self.argv[0].startswith('/')
                or not all(type(a) is str and '\0' not in a for a in self.argv)
                or len(_wire(self.argv)) > 32768 or not _digest(self.image)):
            raise ValueError('explicit pinned local stdout-only execution required')

    def describe(self):
        return dict(kind='rootless/1', argv=list(self.argv), image=self.image, engine=self.engine,
                    network='none', mounts=[], filesystem='readonly', pids=64, memory_mb=256,
                    cpus=1, tmp_mb=16, control_seconds=15)


def _context(engine):
    uid = os.getuid()
    if (not uid or uid != os.geteuid() or engine not in ('/usr/bin/podman','/usr/local/bin/podman')
            or not os.access(engine, os.X_OK)):
        raise Unavailable('requires an existing trusted local rootless engine')
    try:
        runtime = _private(Path('/run/user') / str(uid))
        env = dict(HOME=pwd.getpwuid(uid).pw_dir, PATH='/usr/local/bin:/usr/bin:/bin',
                   XDG_RUNTIME_DIR=str(runtime), LC_ALL='C.UTF-8')
    except (OSError, KeyError, ValueError):
        raise Unavailable('no verified local user context') from None
    if (runtime / 'bus').is_socket():
        env['DBUS_SESSION_BUS_ADDRESS'] = 'unix:path=' + str(runtime / 'bus')
    return env


async def _client(engine, args, controls, ok=0):
    env = _context(engine)
    event = dict(command='create' if args[0] == '--hooks-dir' else args[0],
                 subcommand=args[1] if args[0] in ('image','container') else None, direct_reaped=False)
    if args[0] in ('rm','container'):
        event['container'] = args[-1]
    controls.append(event)

    def seen(child):
        event['pid'] = child.pid

    out, err, code = await _spawn([engine, '--remote=false', *args], '/', env,
                                  15, 1 << 20, b'', seen)
    event.update(code=code, direct_reaped=True, stdout_sha256=_sha(out), stderr_sha256=_sha(err))
    if code != ok:
        raise Unavailable('local lifecycle control unsuccessful')
    return out


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('duplicate engine metadata')
    return obj


def _decode(raw):
    def invalid(_):
        raise ValueError('nonfinite engine metadata')
    return json.loads(raw, object_pairs_hook=_unique, parse_constant=invalid)


async def inspect_image(engine, reference, controls):
    """Explicit local deployment preflight. Resolves an already reviewed local reference once."""
    if not _digest(reference) and not re.fullmatch(r'localhost/[A-Za-z0-9._/-]+:[A-Za-z0-9._-]+', reference):
        raise ValueError('expected approved local reference or full image ID')
    try:
        host = _decode(await _client(engine, ['info','--format','json'], controls))['host']
        if host['security']['rootless'] is not True or host['cgroupVersion'] != 'v2':
            raise Unavailable('needs rootless Podman and cgroup v2')
        image, = _decode(await _client(engine, ['image','inspect',reference], controls))
        digest = _identifier(image.get('Id') or image['ID'])
        if _digest(reference) and digest != reference:
            raise Unavailable('image identity mismatch')
        return digest
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        raise Unavailable('rootless context or local image unverifiable') from None


def _create_args(worker, token, slot):
    hooks = slot / 'empty-hooks'
    hooks.mkdir(mode=0o700)
    return ['--hooks-dir', str(hooks), 'create', '-i', '--name', 'rw-' + token,
            '--cidfile', str(slot / 'id'), '--label', 'rw.ticket=' + token,
            '--pull=never', '--network=none', '--http-proxy=false', '--image-volume=ignore',
            '--read-only', '--cap-drop=ALL', '--security-opt=no-new-privileges',
            '--userns=keep-id', '--user', f'{os.getuid()}:{os.getgid()}',
            '--pid=private', '--ipc=private', '--uts=private', '--cgroupns=private',
            '--log-driver=none', '--cpus=1', '--pids-limit=64', '--memory=256m',
            '--cgroup-conf=memory.swap.max=0', '--ulimit=core=0:0', '--unsetenv-all',
            '--env=HOME=/tmp', '--env=LANG=C.UTF-8', '--env=PATH=/usr/local/bin:/usr/bin:/bin',
            '--tmpfs=/tmp:rw,nosuid,nodev,noexec,size=16m,mode=1777',
            '--workdir=/tmp', '--entrypoint', worker.argv[0], worker.image, *worker.argv[1:]]


async def _owned(worker, token, cid, controls):
    row, = _decode(await _client(worker.engine, ['container','inspect',cid], controls))
    if (_identifier(row.get('Id') or row['ID']) != cid or row['Name'].lstrip('/') != 'rw-' + token
            or _identifier(row['Image']) != worker.image or row['Config']['Labels']['rw.ticket'] != token):
        raise ValueError('unverified container incarnation')
    return row['State']


def removal_proved(result):
    """A missing listing alone, an error or a successful client exit cannot release."""
    cid = result.get('container')
    controls = result.get('controls', [])
    if not (_digest(cid) and result.get('removed') == cid and result.get('absent') == cid
            and result.get('direct_reaped') is True and len(controls) in (7, 8)):
        return False
    stages = [('info', None), ('image','inspect'), ('create', None)]
    stages.extend([('container','inspect')] * (len(controls) - 5))
    stages.extend([('rm', None), ('container','exists')])
    return all((record.get('command'), record.get('subcommand')) == stage
               and record.get('direct_reaped') is True
               and record.get('code') == int(stage == ('container','exists'))
               and (stage[0] not in ('rm','container') or record.get('container') == cid)
               for stage, record in zip(stages, controls))


_FAILURES = (Unavailable, ValueError, OverflowError, OSError, TypeError, KeyError, AttributeError)


async def _container(op, request, slot, result, seen):
    worker = op.worker
    token = request['ticket']
    controls = result['controls'] = []
    try:
        result['image'] = await inspect_image(worker.engine, worker.image, controls)
    except Unavailable:
        result['E'] = 'unavailable'
        if any(not event['direct_reaped'] for event in controls):
            result['R'] = 'unknown'
        return result
    except asyncio.CancelledError:
        result.update(E='cancelled', R='unknown')
        raise
    owned = None
    client = None

    def capture(proc):
        nonlocal client
        client = proc
        seen(proc)

    try:
        result.update(E='not_entered', R='unknown', M='result_only', V='unknown')
        created = await _client(worker.engine, _create_args(worker, token, slot), controls)
        cid = _identifier(created.decode('ascii').strip())
        if _read(slot / 'id', 128).decode('ascii').strip() != cid:
            raise ValueError('conflicting container ID')
        await _owned(worker, token, cid, controls)
        owned = result['container'] = cid
        _create(slot / 'launch', dict(ticket=token, binding=request['binding'], container=cid))
        result['E'] = 'uncertain'
        data, err, code = await _spawn([worker.engine, '--remote=false', 'start', '-ai', cid], '/',
                                      _context(worker.engine), op.seconds, op.bytes_limit,
                                      request['data'].encode(), capture)
        result.update(stderr_bytes=len(err), stderr_sha256=_sha(err), client_exit=code)
        state = await _owned(worker, token, cid, controls)
        if (state.get('Running') is not False or state.get('Status') not in ('exited', 'stopped')
                or type(state.get('ExitCode')) is not int or not state.get('FinishedAt')):
            raise ValueError('execution not confirmed')
        result.update(exit=state['ExitCode'], E='exited' if not code and not state['ExitCode'] else 'failed')
        _value(op, slot, data, result)
    except asyncio.CancelledError:
        result['E'] = 'cancelled'
        raise
    except TimeoutError:
        result['E'] = 'timed_out'
    except _FAILURES:
        result['E'] = 'unverified'
    finally:
        if client is not None:
            result.update(direct_reaped=client.returncode is not None, client_exit=client.returncode)
        if owned:
            try:
                await _owned(worker, token, owned, controls)
                rm = await _client(worker.engine, ['rm','--force','--time=2', owned], controls)
                result['removed'] = _identifier(rm.decode('ascii').strip())
                await _client(worker.engine, ['container', 'exists', owned], controls, ok=1)
                result['absent'] = owned
                if removal_proved(result):
                    result['R'] = 'released'
            except _FAILURES:
                result['R'] = 'unknown'
    return result
