"""One physical direct launch inside an already admitted public Function."""
from __future__ import annotations

import asyncio
from pathlib import Path
import os
import sys

from .operations import Report, Worker, _digest, _create, _private, _read, _sha, _sync, _wire


async def _bounded(reader, maximum):
    data = bytearray()
    while chunk := await reader.read(min(8192, maximum + 1 - len(data))):
        data.extend(chunk)
        if len(data) > maximum:
            raise OverflowError('stream bound exceeded')
    return bytes(data)


async def _feed(proc, data):
    if not data:
        return
    try:
        proc.stdin.write(data)
        await proc.stdin.drain()
    finally:
        proc.stdin.close()
    await proc.stdin.wait_closed()


async def _spawn(argv, cwd, env, seconds, limit, data, seen):
    # Only reviewed non-detaching executables on the local host. The spawn
    # task retains responsibility if cancellation races process creation.
    async def open_child():
        proc = await asyncio.create_subprocess_exec(
            *argv, cwd=cwd, env=env,
            # Empty requests have no pipe write or drain to race an early exit.
            stdin=asyncio.subprocess.PIPE if data else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            limit=limit + 1, close_fds=True)
        if abandoned:
            await _reap(proc)
        return proc

    abandoned = False
    opening = asyncio.create_task(open_child())
    proc = None
    streams = []
    try:
        async with asyncio.timeout(seconds):
            proc = await asyncio.shield(opening)
            seen(proc)
            streams = [asyncio.create_task(coro) for coro in (
                _bounded(proc.stdout, limit), _bounded(proc.stderr, limit),
                _feed(proc, data), proc.wait())]
            stdout, stderr, _, code = await asyncio.gather(*streams)
            return stdout, stderr, code
    finally:
        for task in streams:
            if not task.done():
                task.cancel()
        if streams:
            await asyncio.gather(*streams, return_exceptions=True)
        if proc is None:
            abandoned = True
            # Bounded custody even when the caller itself was cancelled.
            try:
                async with asyncio.timeout(2):
                    proc = await asyncio.shield(opening)
            except (OSError, TimeoutError):
                pass
            if proc is not None:
                seen(proc)
        if proc is not None and proc.returncode is None:
            await _reap(proc)


async def _reap(proc):
    if proc.returncode is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
    try:
        async with asyncio.timeout(2):
            await asyncio.gather(proc.stdout.read(), proc.stderr.read(), proc.wait())
    except TimeoutError:
        pass


def _read_match(path, expected, maximum):
    try:
        return _read(path, maximum) == expected
    except (OSError, ValueError):
        return False


def _material(op, work, released):
    if op.profile == 'A':
        return 'result_only'
    try:
        data = _read(work / 'material', op.bytes_limit)
    except FileNotFoundError:
        return 'absent' if released else 'unknown'
    except (ValueError, OSError):
        # A known ordinary file at this fresh private target still establishes
        # change, even if oversized or not fully observable. No link traversal.
        import stat
        try:
            return 'present' if stat.S_ISREG((work / 'material').lstat().st_mode) else 'unknown'
        except OSError:
            return 'unknown'
    return 'complete' if released and _sha(data) == op.material_digest else 'present'


def report_valid(op, mode, report):
    """Validate the observed facts before returning even an adverse OBS."""
    from typing import get_args, get_type_hints
    if type(report) is not dict or not Report.__required_keys__.issubset(report):
        return False
    hints = get_type_hints(Report)
    if any(report[k] not in get_args(hints[k]) for k in ('E', 'M', 'R', 'V')):
        return False
    if (not _digest(report['ticket']) or type(report['subject']) is not str
            or report['mode'] != mode or report['binding'] != op.identity(mode)
            or any(report[k] is not None and type(report[k]) is not int for k in ('exit', 'pid'))
            or report['sha256'] is not None and not _digest(report['sha256'])
            or report['E'] == 'exited' and report['exit'] != 0
            or report['R'] == 'released' and report.get('direct_reaped') is not True
            or report['R'] == 'not_acquired' and report['pid'] is not None
            or mode == 'OBS' and report['M'] not in ('unknown', 'result_only', 'not_dispatched')):
        return False
    if report['V'] != 'valid':
        return report['value'] is None
    return (type(report['value']) is str and len(report['value'].encode()) <= op.bytes_limit
            and _sha(report['value'].encode()) == report['sha256']
            and op.expected in (None, report['sha256']))


def accepts(op, mode, report):
    """Entire positive conjunction. Only meaningful at the direct success edge."""
    if not report_valid(op, mode, report):
        return False
    if type(op.worker) is not Worker:
        from .podman import removal_proved
        if not removal_proved(report) or report.get('image') != op.worker.image:
            return False
    return (type(report['pid']) is int and report['pid'] > 0 and report['E'] == 'exited'
            and report['M'] == ('complete' if op.profile == 'B' else 'result_only')
            and report['R'] == 'released' and report['V'] == 'valid')


def _value(op, work, data, result):
    try:
        if op.worker.file_result:
            data = _read(work / 'result', op.bytes_limit)
        if data is None:
            return
        result['sha256'] = _sha(data)
        result['V'] = 'invalid'
        value = data.decode('utf-8')
        if op.expected is None or op.expected == result['sha256']:
            result.update(value=value, V='valid')
    except FileNotFoundError:
        result['V'] = 'missing'
    except (ValueError, OSError):
        pass


async def _perform(op, request, mode):
    """Called by the native bridge only. No automatic iteration or retry."""
    if request['mode'] != mode:
        raise ValueError('wrong admission declaration')
    slot = op.directory(request)
    token = request['ticket']
    worker = op.worker
    basis = dict(ticket=token, binding=request['binding'])
    result = dict(**basis, mode=mode, subject=request['subject'], E='not_entered', M='not_dispatched',
                  R='not_acquired', V='n/a', exit=None, value=None, sha256=None, pid=None)
    # Before the first suspension point. Journal remains after workspace cleanup.
    _create(slot / 'spent', basis)
    try:
        _create(op.lock, basis)
    except FileExistsError:
        result['E'] = 'conflict'
        _create(slot / 'observed', result)
        return result

    work = slot / 'work'
    work.mkdir(mode=0o700)
    _sync(slot)
    proc = None

    def seen(child):
        nonlocal proc
        proc = child
        result.update(pid=child.pid, E='entered')
        _create(slot / 'child', dict(**basis, pid=child.pid))

    try:
        if type(worker) is not Worker:
            from .podman import _container
            return await _container(op, request, slot, result, seen)
        executable = Path(worker.argv[0])
        if not os.access(executable, os.X_OK) or not executable.is_file():
            result['E'] = 'unavailable'
            return result
        if worker.executable_sha256:
            try:
                pinned = _sha(_read(executable, 64 << 20)) == worker.executable_sha256
            except (OSError, ValueError):
                pinned = False
            if not pinned:
                result['E'] = 'unavailable'
                return result
        _create(slot / 'launch', basis)
        result.update(E='uncertain', R='unknown', V='unknown', M='unknown')
        data = None
        try:
            data, err, code = await _spawn(
                worker.argv, work, {'RW_TICKET': token, 'LANG': 'C.UTF-8'},
                op.seconds, op.bytes_limit, request['data'].encode(), seen)
            result.update(E='exited' if not code else 'signalled' if code < 0 else 'failed',
                          stderr_bytes=len(err), stderr_sha256=_sha(err))
        except asyncio.CancelledError:
            result['E'] = 'cancelled'
            raise
        except TimeoutError:
            result['E'] = 'timed_out'
        except OverflowError:
            result['E'] = 'oversized'
        except OSError:
            result['E'] = 'io_error'
        finally:
            if proc is not None:
                result['exit'] = proc.returncode
                result['direct_reaped'] = proc.returncode is not None
                if proc.returncode is not None and (not worker.release_note or
                        _read_match(work / 'released', token.encode(), 64)):
                    result['R'] = 'released'
                result['M'] = _material(op, work, result['R'] == 'released')
                _value(op, work, data, result)
        return result
    finally:
        error = sys.exception()
        try:
            _create(slot / 'observed', result)
            # Only this holder removes its fence. Unknown release never unlocks.
            if result['R'] in ('released', 'not_acquired'):
                if _read(op.lock, 512) != _wire(basis):
                    raise ValueError('resource ownership mismatch')
                op.lock.unlink()
                _sync(op.root)
        except Exception:
            if not isinstance(error, asyncio.CancelledError):
                raise
            # A failed journal write or cleanup cannot mask cancellation.
            error.add_note('attempt evidence or lock cleanup incomplete')
