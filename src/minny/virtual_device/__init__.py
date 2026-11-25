"""Expose Unix MicroPython as a serial device on macOS and Linux.

On macOS or Linux, `minny.virtual_device` exposes a Unix MicroPython interpreter as a serial port.
It requires Minny and a recent standard Unix MicroPython build with raw REPL and `os.VfsPosix`
support. The launcher uses only Python's standard library:

```bash
python -m minny.virtual_device
```

From a source checkout, use `uv run python -m minny.virtual_device`. Pass `--fs /path/to/directory`
to select another device filesystem.

Keep it running in a separate terminal and connect through the printed symlink under
`~/.minny/virtual-devices/`, for example `./launch.sh --port ~/.minny/virtual-devices/ttys005
deploy --project /path/to/project` or `tio ~/.minny/virtual-devices/ttys005`. Link names come from
the real PTY name: `/dev/ttys005` becomes `ttys005` on macOS, and `/dev/pts/3` becomes `pts-3` on
Linux. The virtual port has no USB identity for board autodetection. Connect one client at a time
to each device. Multiple launchers can run concurrently, each publishing its own link.

Thonny's port dropdown currently lists discovered devices and does not allow typing a PTY path.
With Thonny closed, set the following values in its `configuration.ini`, substituting the full
absolute path printed by the launcher, then start Thonny. The symlink path can change between
launcher sessions. This bypasses the dropdown; opening the interpreter settings may require
reapplying these values afterward.

```ini
[run]
backend_name = GenericMicroPython

[GenericMicroPython]
port = /Users/your-name/.minny/virtual-devices/ttys005
```

The launcher uses `micropython` from `PATH`. The device's `/` maps to the persistent directory
`~/.minny/virtual-fs`, containing a `lib` directory. Use `--fs /path/to/directory` to select
another persistent filesystem. Minny deployment manages this directory as device content and may
prune undeclared files. Concurrent launchers may share this directory; filesystem access is not
synchronized. Soft resets restart the interpreter with fresh VM state, the same filesystem, and the
previous REPL mode. Ctrl-C through the serial connection interrupts running code; Ctrl-C in the
launcher terminal stops that device and removes only its symlink, preserving the filesystem and
other devices' links. An unclean shutdown can leave a stale symlink; a subsequent launcher replaces
it if it receives the same PTY name.

On startup and every soft reset, `boot.py` runs in the REPL's global namespace. If it
completes successfully, `main.py` runs in the same namespace when starting in normal REPL mode;
raw REPL resets skip `main.py`. Missing startup files are ignored. Startup errors and Ctrl-C
interruptions print a traceback and fall through to the REPL; a failed `boot.py` skips `main.py`.
Startup programs may run indefinitely and can be interrupted through the serial connection.

The launcher extends Unix MicroPython's `machine` module with `unique_id()`, returning the SHA-256
digest of the resolved host filesystem path as bytes. The same location, including symlink aliases,
has the same ID across resets and launcher sessions; different filesystem locations have different
IDs. The extension is loaded from Minny's installation before mounting the device filesystem and
registered in `sys.modules`, so deployment cannot prune it. Other public `machine` attributes come
from Unix MicroPython.

This tests the serial REPL and filesystem operations, not hardware peripherals, USB behavior, or
CircuitPython. The filesystem mapping is not a security sandbox for untrusted code. Integration
tests in `tests/test_virtual_device.py` run when Unix MicroPython is on `PATH` and otherwise skip.
"""

import argparse
import errno
import hashlib
import os
import pty
import select
import shutil
import signal
import sys
import termios
import time
import tty
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path

RAW_PROMPT = b"raw REPL; CTRL-B to exit\r\n>"
NORMAL_PROMPT = b"\r\n>>> "
READY = b"__virtual_device_ready__\n"
STARTUP_DONE = b"__virtual_device_startup_done__\n"


def read_pty(fd: int) -> bytes | None:
    """Return bytes, EOF (including Linux PTY EIO), or None when not ready."""
    try:
        return os.read(fd, 4096)
    except BlockingIOError:
        return None
    except OSError as e:
        if e.errno != errno.EIO:
            raise
        return b""


def write_all(fd: int, data: bytes) -> None:
    while data:
        data = data[os.write(fd, data) :]


def read_until(fd: int, suffix: bytes, timeout: float = 5) -> bytes:
    result = bytearray()
    deadline = time.monotonic() + timeout
    while not result.endswith(suffix):
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise RuntimeError(f"MicroPython did not reach {suffix!r}: {bytes(result)!r}")
        data = read_pty(fd)
        if data is None:
            continue
        if not data:
            raise RuntimeError(f"MicroPython exited during startup: {bytes(result)!r}")
        result.extend(data)
    return bytes(result)


class Interpreter:
    def __init__(self, executable: str, root: Path):
        self.executable = executable
        self.root = root.resolve()
        self.device_id = hashlib.sha256(os.fsencode(self.root)).digest()
        self.pid: int | None = None
        self.fd: int | None = None

    def start(self, raw: bool) -> None:
        # Keep initialization outside the device filesystem, so deployment cannot delete it.
        bootstrap = f"""
def _virtual_device_setup():
    import os, sys
    sys.path[:] = [{str(Path(__file__).resolve().parent)!r}]
    import _virtual_machine
    import _startup
    _virtual_machine._device_id = {self.device_id!r}
    _virtual_machine.__name__ = 'machine'
    sys.modules['machine'] = _virtual_machine
    fs = os.VfsPosix({str(self.root)!r})
    os.umount('/')
    os.mount(fs, '/')
    os.chdir('/')
    sys.path[:] = ['', '/lib']
    sys.argv[:] = ['']
    print('__virtual_device_ready__')
_virtual_device_setup()
del _virtual_device_setup
__import__('sys').stdin.read(1)
__import__('_startup').run({raw!r}, globals())
print('__virtual_device_startup_done__')
"""
        pid, fd = pty.fork()
        if pid == 0:
            try:
                # MicroPython restores this mode while executing code. ISIG makes serial
                # Ctrl-C generate SIGINT, including in a busy loop which never reads stdin.
                tty.setraw(0)
                attrs = termios.tcgetattr(0)
                attrs[3] |= termios.ISIG
                termios.tcsetattr(0, termios.TCSANOW, attrs)
                os.chdir(self.root)
                env = os.environ.copy()
                # Unix REPL history uses host libc file I/O, bypassing VFS. Disable it.
                env.pop("HOME", None)
                env.pop("MICROPYINSPECT", None)
                env["MICROPYPATH"] = "/lib"
                os.execve(self.executable, [self.executable, "-i", "-c", bootstrap], env)
            except BaseException as e:
                os.write(2, f"Could not start MicroPython: {e}\n".encode())
                os._exit(1)

        self.pid, self.fd = pid, fd
        # Only wait for our setup, never for user programs to finish. Releasing this
        # handshake starts boot.py/main.py; the relay handles their output and input.
        read_until(fd, READY)
        write_all(fd, b"\x00")
        os.set_blocking(fd, False)

    def close(self, *, terminate: bool = True) -> None:
        exitcode = 0
        if self.pid is not None:
            if terminate:
                # Kill the interpreter's session, including any subprocesses it started.
                try:
                    os.killpg(self.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            _, status = os.waitpid(self.pid, 0)
            exitcode = os.waitstatus_to_exitcode(status)
            self.pid = None
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None
        if not terminate and exitcode != 0:
            raise RuntimeError(f"MicroPython stopped with status {exitcode}")


def relay(
    master: int, child: int, to_client: bytearray, to_interpreter: bytearray, raw: bool
) -> Iterator[bytes]:
    """Forward bytes until the interpreter exits, yielding its output for mode detection.

    The caller owns the queues so pending bytes survive interpreter restarts.
    """
    previous_was_cr = False
    startup_done = False
    waiting_for_raw_prompt = False
    startup_buffer = b""
    while True:
        # Bound queued data and use nonblocking writes so Ctrl-C also works when a
        # client is disconnected or the running program produces lots of output.
        readers = []
        if len(to_interpreter) < 65536:
            readers.append(master)
        if len(to_client) < 65536:
            readers.append(child)
        writers = [fd for fd, pending in ((master, to_client), (child, to_interpreter)) if pending]
        readable, writable, _ = select.select(readers, writers, [], 0.1)
        for fd in writable:
            pending = to_client if fd == master else to_interpreter
            try:
                size = os.write(fd, pending)
                del pending[:size]
            except BlockingIOError:
                pass
            except OSError as e:
                if fd != child or e.errno != errno.EIO:
                    raise
                # The child may have exited before we consumed its final output.
        for fd in readable:
            data = read_pty(fd)
            if data is None:
                continue
            if fd == master:
                to_interpreter.extend(data)
            elif data:
                if not startup_done:
                    startup_buffer += data
                    before, marker, after = startup_buffer.partition(STARTUP_DONE)
                    if marker:
                        startup_done = True
                        data = before
                        startup_buffer = b""
                        if raw:
                            to_interpreter.extend(b"\x01")
                            waiting_for_raw_prompt = True
                            startup_buffer = after
                        else:
                            data += after
                    else:
                        # Retain only a possible incomplete marker, streaming script output.
                        keep = min(len(startup_buffer), len(STARTUP_DONE) - 1)
                        while keep and not STARTUP_DONE.startswith(startup_buffer[-keep:]):
                            keep -= 1
                        size = len(startup_buffer) - keep
                        data, startup_buffer = startup_buffer[:size], startup_buffer[size:]
                elif waiting_for_raw_prompt:
                    startup_buffer += data
                    data = b""
                if waiting_for_raw_prompt and RAW_PROMPT in startup_buffer:
                    # Hide the Unix interpreter's intermediate friendly banner/prompt.
                    data += RAW_PROMPT + startup_buffer.split(RAW_PROMPT, 1)[1]
                    waiting_for_raw_prompt = False
                    startup_buffer = b""
                if not data:
                    continue
                # Unix MicroPython relies on terminal output processing for CRLF.
                # Our raw PTY disables that, so normalize lone LF here, including
                # when an existing CRLF is split between reads.
                starts_with_lf = data.startswith(b"\n")
                ends_with_cr = data.endswith(b"\r")
                data = data.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
                if previous_was_cr and starts_with_lf:
                    data = data[1:]
                previous_was_cr = ends_with_cr
                to_client.extend(data)
                yield data
            else:
                return


def serve(executable: str, root: Path, devices_dir: Path) -> None:
    with ExitStack() as stack:
        devices_dir.mkdir(parents=True, exist_ok=True)
        root.mkdir(parents=True, exist_ok=True)
        (root / "lib").mkdir(exist_ok=True)
        master, slave = pty.openpty()
        stack.callback(os.close, master)
        # Keeping the slave open also keeps the PTY alive between client connections.
        stack.callback(os.close, slave)
        tty.setraw(slave)
        os.set_blocking(master, False)
        interpreter = Interpreter(executable, root)
        stack.callback(interpreter.close)
        interpreter.start(raw=False)
        to_client = bytearray()
        to_interpreter = bytearray()
        raw = False
        target = Path(os.ttyname(slave))
        # /dev/ttys005 -> ttys005 on macOS; /dev/pts/3 -> pts-3 on Linux.
        device_link = devices_dir / str(target.relative_to("/dev")).replace("/", "-")
        # Recover stale links after an unclean shutdown, but never overwrite a file.
        if device_link.is_symlink():
            device_link.unlink()
        device_link.symlink_to(target)
        stack.callback(device_link.unlink, missing_ok=True)
        print(f"Serial port: {device_link}", flush=True)
        print(f"Filesystem: {root}", flush=True)
        print("Use Ctrl-C here to stop the device.", flush=True)

        while True:
            assert interpreter.fd is not None
            output_tail = b""
            for data in relay(master, interpreter.fd, to_client, to_interpreter, raw):
                # Recognize REPL mode across read boundaries, preserving it on reset.
                output_tail += data
                raw_pos = output_tail.rfind(RAW_PROMPT)
                normal_pos = output_tail.rfind(NORMAL_PROMPT)
                if raw_pos >= 0 or normal_pos >= 0:
                    raw = raw_pos > normal_pos
                    output_tail = output_tail[max(raw_pos, normal_pos) + 1 :]
                output_tail = output_tail[-len(RAW_PROMPT) :]
            interpreter.close(terminate=False)
            to_client.extend(b"MPY: soft reboot\r\n")
            interpreter.start(raw=raw)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    minny_dir = Path.home() / ".minny"
    parser.add_argument(
        "--fs",
        type=Path,
        default=minny_dir / "virtual-fs",
        help="persistent device filesystem directory (default: ~/.minny/virtual-fs)",
    )
    args = parser.parse_args()
    executable = shutil.which("micropython")
    if executable is None:
        parser.error("MicroPython executable not found on PATH")
    try:
        serve(executable, args.fs.expanduser().resolve(), minny_dir / "virtual-devices")
    except KeyboardInterrupt:
        print("\nVirtual device stopped.")
    except (OSError, RuntimeError) as e:
        print(f"Virtual device failed: {e}", file=sys.stderr)
        return 1
    return 0
