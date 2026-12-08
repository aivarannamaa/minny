"""Blocking client API backed by a reader and a writer thread."""

from __future__ import annotations

import io
import os
import queue
import shlex
import struct
import subprocess
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass
from importlib.resources import files
from typing import Any, BinaryIO, Self, TypeAlias

from minny.ssh._askpass_server import askpass_server, wait_with_askpass
from minny.ssh.agent import (
    CHUNK_SIZE,
    VERSION,
    FrameReader,
    Header,
    ProtocolError,
    encode_frame,
)

RemotePath: TypeAlias = str | os.PathLike[str]
LocalPath: TypeAlias = str | os.PathLike[str]
Progress: TypeAlias = Callable[[int, int | None], None]
_BUFFER_LIMIT: int = 1024 * 1024

# Use descriptor reads so Python buffering cannot consume the first protocol frame.
_LOADER: str = """import os
import sys

def read_exact(size: int) -> bytearray:
    data = bytearray()
    while len(data) < size:
        chunk = os.read(0, min(size - len(data), 65536))
        if not chunk:
            raise EOFError('Incomplete agent source')
        data.extend(chunk)
    return data

n: int = int.from_bytes(read_exact(4), 'big')
if not 0 < n <= 4 * 1024 * 1024:
    raise ValueError('Invalid agent source length')
source: bytearray = read_exact(n)
if sys.version_info < (3, 9):
    version: str = '.'.join(map(str, sys.version_info[:3]))
    raise SystemExit('Minny SSH agent requires Python 3.9 or newer (found ' + version + ').')
exec(compile(source, '<minny-ssh-agent>', 'exec'), {'__name__': '__main__'})
"""


class ConnectionLost(ConnectionError):
    """The session is unusable; an operation sent to it may have completed."""


class OperationTimeout(TimeoutError):
    """A request timed out. The session was aborted and its outcome is unknown."""


class RemoteError(Exception):
    """A rejected request, distinct from a remote filesystem error."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class TransferCancelled(Exception):
    """The caller cancelled a transfer."""


@dataclass(frozen=True)
class SessionInfo:
    home: str
    initial_cwd: str
    platform: str
    agent_python_version: tuple[int, ...]


@dataclass(frozen=True)
class FileInfo:
    kind: str
    size: int
    mode: int
    mtime_ns: int


@dataclass(frozen=True)
class DirectoryEntry:
    name: str
    info: FileInfo


def _path(path: RemotePath) -> str:
    value = os.fspath(path)
    if not value.startswith("/") or "\0" in value:
        raise ValueError("Remote paths must be absolute POSIX paths")
    return value


def _remote_error(header: Header) -> Exception:
    if header.get("errno") is not None:
        return OSError(header["errno"], header["message"], header.get("filename"))
    return RemoteError(header.get("code", "os_error"), header["message"])


class _ReadPipe(io.RawIOBase):
    """Bounded pipe; closing a consumer discards subsequent bytes."""

    def __init__(self) -> None:
        super().__init__()
        self.condition = threading.Condition()
        self.buffer = bytearray()
        self.eof = False
        self.discarding = False
        self.error: Exception | None = None

    def readable(self) -> bool:
        return True

    def feed(self, data: bytes) -> None:
        with self.condition:
            while len(self.buffer) + len(data) > _BUFFER_LIMIT and not self.discarding:
                self.condition.wait()
            if not self.discarding:
                self.buffer.extend(data)
                self.condition.notify_all()

    def finish(self, error: Exception | None = None) -> None:
        with self.condition:
            if not self.eof:
                self.eof = True
                self.error = error
            self.condition.notify_all()

    def discard(self) -> None:
        with self.condition:
            self.discarding = True
            self.buffer.clear()
            self.condition.notify_all()

    def readinto(self, target: Any) -> int:
        self._checkClosed()
        with self.condition:
            while not self.buffer and not self.eof:
                self.condition.wait()
            if self.buffer:
                size = min(len(target), len(self.buffer))
                target[:size] = self.buffer[:size]
                del self.buffer[:size]
                self.condition.notify_all()
                return size
            if self.error:
                raise self.error
            return 0

    def close(self) -> None:
        self.discard()
        super().close()


class _Stdin(io.RawIOBase):
    def __init__(self, process: RemoteProcess) -> None:
        super().__init__()
        self.process = process

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        self._checkClosed()
        process = self.process
        session = process._session
        chunk = bytes(memoryview(data)[:CHUNK_SIZE])
        if not chunk:
            return 0
        with process._condition:
            while not process._credit and not process._input_closed and process._error is None:
                process._condition.wait()
            if process._error:
                raise process._error
            if process._input_closed:
                raise BrokenPipeError("Remote stdin is closed")
            chunk = chunk[: process._credit]
            process._credit -= len(chunk)
        session._request("stdin", chunk, run_id=process._run_id)
        return len(chunk)

    def close(self) -> None:
        if not self.closed:
            process = self.process
            try:
                if not process._session.closed and process.poll() is None:
                    process._session._request("eof", run_id=process._run_id)
            finally:
                super().close()


class RemoteProcess:
    """One run. Drain stdout and stderr while writing stdin or waiting."""

    def __init__(self, session: Session, header: Header) -> None:
        self._session = session
        self._run_id: str = header["run_id"]
        self._condition = threading.Condition()
        self._credit: int = header["stdin_credit"]
        self._input_closed = False
        self._error: Exception | None = None
        self._returncode: int | None = None
        self._stdout = _ReadPipe()
        self._stderr = _ReadPipe()
        self.stdout = io.BufferedReader(self._stdout)
        self.stderr = io.BufferedReader(self._stderr)
        self.stdin = io.BufferedWriter(_Stdin(self))

    @property
    def returncode(self) -> int | None:
        return self.poll()

    def poll(self) -> int | None:
        with self._condition:
            if self._error:
                raise self._error
            return self._returncode

    def wait(self, timeout: float | None = None) -> int:
        with self._condition:
            if not self._condition.wait_for(
                lambda: self._returncode is not None or self._error is not None, timeout
            ):
                raise TimeoutError("Process has not exited")
            if self._error:
                raise self._error
            assert self._returncode is not None
            return self._returncode

    def interrupt(self, *, timeout: float | None = None) -> None:
        self._signal("interrupt", timeout)

    def kill(self, *, timeout: float | None = None) -> None:
        self._signal("kill", timeout)

    def _signal(self, op: str, timeout: float | None) -> None:
        if self.poll() is not None:
            return
        try:
            self._session._request(op, run_id=self._run_id, timeout=timeout)
        except RemoteError as exc:
            # The exit event can race with the control request.
            if exc.code != "unknown_run":
                raise

    def _event(self, header: Header, payload: bytes) -> None:
        event = header["event"]
        if event in ("stdout", "stderr"):
            (self._stdout if event == "stdout" else self._stderr).feed(payload)
        elif event == "exit":
            self._stdout.finish()
            self._stderr.finish()
            with self._condition:
                self._returncode = header["returncode"]
                self._input_closed = True
                self._condition.notify_all()
        elif event in ("stdin_credit", "stdin_closed"):
            with self._condition:
                if event == "stdin_credit":
                    self._credit += header["amount"]
                else:
                    self._input_closed = True
                self._condition.notify_all()
        else:
            raise ProtocolError("Unknown process event")

    def _fail(self, error: Exception) -> None:
        self._stdout.discard()
        self._stderr.discard()
        self._stdout.finish(error)
        self._stderr.finish(error)
        with self._condition:
            self._error = error
            self._condition.notify_all()


class _Download:
    def __init__(self, header: Header) -> None:
        self.transfer_id: str = header["transfer_id"]
        self.size: int = header["size"]
        self.pipe = _ReadPipe()

    def event(self, header: Header, payload: bytes) -> None:
        if header["event"] == "file_data":
            self.pipe.feed(payload)
        elif header["event"] == "file_end":
            self.pipe.finish()
        elif header["event"] == "file_error":
            self.pipe.finish(_remote_error(header))
        else:
            raise ProtocolError("Unknown download event")


class Session:
    """Own an agent subprocess. Normally created by connect()."""

    def __init__(
        self,
        process: subprocess.Popen[bytes],
        *,
        timeout: float = 15,
        _wait_for_hello: Callable[[Future[Header], float], Header] | None = None,
    ) -> None:
        assert (
            process.stdin is not None and process.stdout is not None and process.stderr is not None
        )
        self._transport = process
        self._input = process.stdin
        self._output = process.stdout
        self._stderr = process.stderr
        self._lock = threading.RLock()
        self._ordinary = threading.Lock()
        self._file_operation = threading.Lock()
        self._pending: dict[str, tuple[Future[Header], Callable[[Header], None] | None]] = {}
        self._processes: dict[str, RemoteProcess] = {}
        self._downloads: dict[str, _Download] = {}
        self._listings: dict[str, tuple[list[DirectoryEntry], Future[None]]] = {}
        self._sequence = 0
        self._error: Exception | None = None
        self._closing = False
        self._diagnostics = bytearray()
        self._outgoing: queue.Queue[bytes | None] = queue.Queue()
        self._hello: Future[Header] = Future()
        self._threads = [
            threading.Thread(target=self._read, name="minny-ssh-reader", daemon=True),
            threading.Thread(target=self._write, name="minny-ssh-writer", daemon=True),
            threading.Thread(
                target=self._read_diagnostics, name="minny-ssh-diagnostics", daemon=True
            ),
        ]
        self.files = RemoteFiles(self)
        for thread in self._threads:
            thread.start()
        try:
            source = files("minny.ssh").joinpath("agent.py").read_bytes()
            self._outgoing.put(struct.pack("!I", len(source)) + source)
            self._outgoing.put(encode_frame({"type": "hello", "version": VERSION}))
            header = (
                self._hello.result(timeout)
                if _wait_for_hello is None
                else _wait_for_hello(self._hello, timeout)
            )
            self.info = SessionInfo(
                header["home"],
                header["initial_cwd"],
                header["platform"],
                tuple(header["agent_python_version"]),
            )
        except BaseException as exc:
            self.abort()
            if isinstance(exc, TimeoutError):
                raise OperationTimeout("Agent connection timed out") from exc
            if isinstance(exc, ConnectionLost):
                raise ConnectionLost(
                    str(exc) + ("\n" + self.diagnostics if self.diagnostics else "")
                ) from exc
            raise

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._error is not None

    @property
    def diagnostics(self) -> str:
        with self._lock:
            return self._diagnostics.decode("utf-8", errors="replace")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def start_process(
        self,
        argv: Sequence[str],
        *,
        cwd: RemotePath,
        env: Mapping[str, str | None] | None = None,
    ) -> RemoteProcess:
        result: list[RemoteProcess] = []

        def prepare(header: Header) -> None:
            process = RemoteProcess(self, header)
            self._processes[process._run_id] = process
            result.append(process)

        self._request("run", argv=list(argv), cwd=_path(cwd), env=dict(env or {}), prepare=prepare)
        return result[0]

    def _request(
        self,
        op: str,
        payload: bytes = b"",
        *,
        timeout: float | None = None,
        prepare: Callable[[Header], None] | None = None,
        **values: Any,
    ) -> Header:
        if op in ("interrupt", "kill", "close"):
            return self._exchange(op, payload, timeout, prepare, values)
        with self._ordinary:
            return self._exchange(op, payload, timeout, prepare, values)

    def _exchange(
        self,
        op: str,
        payload: bytes,
        timeout: float | None,
        prepare: Callable[[Header], None] | None,
        values: Header,
    ) -> Header:
        future: Future[Header] = Future()
        with self._lock:
            if self._error:
                raise self._error
            if self._closing and op != "close":
                raise ConnectionLost("Session is closing")
            self._sequence += 1
            request_id = str(self._sequence)
            frame = encode_frame(dict(type="request", id=request_id, op=op, **values), payload)
            self._pending[request_id] = (future, prepare)
            self._outgoing.put(frame)
        try:
            header = future.result(timeout)
        except TimeoutError:
            error = OperationTimeout(f"{op} timed out; its remote outcome is unknown")
            self._fail(error)
            raise error from None
        if header["status"] == "error":
            raise _remote_error(header)
        return header

    def _read(self) -> None:
        reader = FrameReader()
        try:
            while data := self._output.read(CHUNK_SIZE):
                reader.feed(data)
                while (frame := reader.pop()) is not None:
                    self._dispatch(*frame)
            if not self._closing:
                if not self._hello.done():
                    raise ConnectionLost("Agent connection closed before the handshake completed")
                raise ConnectionLost("Agent connection closed; remote outcomes may be unknown")
        except Exception as exc:  # Thread failures must wake every waiter.
            self._fail(exc)

    def _dispatch(self, header: Header, payload: bytes) -> None:
        category = header.get("type")
        if category == "hello":
            if self._hello.done() or header.get("version") != VERSION:
                raise ProtocolError("Invalid agent handshake")
            self._hello.set_result(header)
        elif category == "response":
            with self._lock:
                pending = self._pending.get(header["id"])
                if pending is None:
                    raise ProtocolError("Response for an unknown request")
                future, prepare = pending
                if header["status"] == "ok" and prepare:
                    prepare(header)
                self._pending.pop(header["id"])
                future.set_result(header)
        elif category == "event":
            with self._lock:
                process = self._processes.get(header.get("run_id", ""))
                download = self._downloads.get(header.get("transfer_id", ""))
                listing = self._listings.get(header.get("transfer_id", ""))
            if process is not None:
                process._event(header, payload)
                if header["event"] == "exit":
                    with self._lock:
                        self._processes.pop(process._run_id, None)
            elif download is not None:
                download.event(header, payload)
                if header["event"] in ("file_end", "file_error"):
                    with self._lock:
                        self._downloads.pop(download.transfer_id, None)
            elif listing is not None:
                entries, done = listing
                if header["event"] == "directory_entry":
                    entries.append(DirectoryEntry(header["name"], FileInfo(**header["info"])))
                else:
                    if header["event"] == "file_error":
                        done.set_exception(_remote_error(header))
                    elif header["event"] == "file_end":
                        done.set_result(None)
                    else:
                        raise ProtocolError("Unknown directory event")
                    with self._lock:
                        self._listings.pop(header["transfer_id"], None)
            else:
                raise ProtocolError("Event for an unknown run or transfer")
        else:
            raise ProtocolError("Invalid agent message")

    def _write(self) -> None:
        try:
            while (data := self._outgoing.get()) is not None:
                view = memoryview(data)
                while view:
                    written = self._input.write(view)
                    if not written:
                        raise ConnectionLost("Agent input closed")
                    view = view[written:]
                self._input.flush()
        except (OSError, ValueError) as exc:
            self._fail(ConnectionLost(str(exc)))

    def _read_diagnostics(self) -> None:
        try:
            while data := self._stderr.read(4096):
                with self._lock:
                    self._diagnostics.extend(data)
                    del self._diagnostics[:-65536]
        except OSError:
            pass

    def _fail(self, error: Exception) -> None:
        with self._lock:
            if self._error is not None:
                return
            self._error = error
            pending = list(self._pending.values())
            self._pending.clear()
            processes = list(self._processes.values())
            downloads = list(self._downloads.values())
            listings = list(self._listings.values())
            self._processes.clear()
            self._downloads.clear()
            self._listings.clear()
            if not self._hello.done():
                self._hello.set_exception(error)
            for future, _ in pending:
                future.set_exception(error)
            for _, future in listings:
                if not future.done():
                    future.set_exception(error)
        for process in processes:
            process._fail(error)
        for download in downloads:
            download.pipe.discard()
            download.pipe.finish(error)
        self._outgoing.put(None)
        if self._transport.poll() is None:
            try:
                self._transport.terminate()
            except ProcessLookupError:
                pass

    def abort(self) -> None:
        """Stop transport immediately. Remote cleanup cannot be confirmed."""
        self._fail(ConnectionLost("Session closed; unfinished outcomes may be unknown"))
        try:
            self._transport.wait(timeout=2)
        except subprocess.TimeoutExpired:
            self._transport.kill()
            self._transport.wait()
        for thread in self._threads:
            if thread is not threading.current_thread():
                thread.join(timeout=2)
        for stream in (self._input, self._output, self._stderr):
            stream.close()

    def close(self, *, timeout: float = 5) -> None:
        """Stop the child, discard unread output, and release the connection."""
        try:
            with self._lock:
                if self.closed:
                    return
                self._closing = True
                processes = list(self._processes.values())
                downloads = list(self._downloads.values())
            # Release a reader blocked on unread data so it can see close's reply.
            for process in processes:
                process._stdout.discard()
                process._stderr.discard()
            for download in downloads:
                download.pipe.discard()
            self._request("close", timeout=timeout)
        finally:
            self.abort()


class RemoteFiles:
    """Explicit remote filesystem operations, serialized per session."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def stat(self, path: RemotePath, *, follow_symlinks: bool = True) -> FileInfo:
        with self._session._file_operation:
            header = self._session._request(
                "stat", path=_path(path), follow_symlinks=follow_symlinks
            )
            return FileInfo(**header["info"])

    def listdir(self, path: RemotePath) -> list[DirectoryEntry]:
        entries: list[DirectoryEntry] = []
        done: Future[None] = Future()

        def prepare(header: Header) -> None:
            self._session._listings[header["transfer_id"]] = (entries, done)

        with self._session._file_operation:
            self._session._request("listdir", path=_path(path), prepare=prepare)
            done.result()
        return entries

    def mkdir(self, path: RemotePath, *, parents: bool = False, exist_ok: bool = False) -> None:
        with self._session._file_operation:
            self._session._request("mkdir", path=_path(path), parents=parents, exist_ok=exist_ok)

    def rename(self, source: RemotePath, destination: RemotePath, *, replace: bool = False) -> None:
        with self._session._file_operation:
            self._session._request(
                "rename",
                path=_path(source),
                destination=_path(destination),
                replace=replace,
            )

    def remove(self, path: RemotePath, *, recursive: bool = False) -> None:
        with self._session._file_operation:
            self._session._request("remove", path=_path(path), recursive=recursive)

    def read_bytes(self, path: RemotePath) -> bytes:
        target = io.BytesIO()
        self.download(path, target)
        return target.getvalue()

    def write_bytes(self, path: RemotePath, data: bytes, *, mode: int | None = None) -> None:
        self.upload(io.BytesIO(data), path, mode=mode)

    @staticmethod
    def _check_cancel(cancel_event: threading.Event | None) -> None:
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("Transfer cancelled")

    def upload(
        self,
        source: LocalPath | BinaryIO,
        destination: RemotePath,
        *,
        mode: int | None = None,
        progress_callback: Progress | None = None,
        cancel_event: threading.Event | None = None,
    ) -> None:
        path = _path(destination)
        with self._session._file_operation, ExitStack() as stack:
            self._check_cancel(cancel_event)
            if isinstance(source, (str, os.PathLike)):
                stream = stack.enter_context(open(source, "rb"))
                total: int | None = os.fstat(stream.fileno()).st_size
            else:
                stream = source
                total = None
            header = self._session._request("put", path=path, mode=mode)
            transfer_id = header["transfer_id"]
            published = False
            try:
                completed = 0
                if progress_callback:
                    progress_callback(completed, total)
                while True:
                    self._check_cancel(cancel_event)
                    data = stream.read(CHUNK_SIZE)
                    if not data:
                        break
                    self._session._request("put_data", data, transfer_id=transfer_id)
                    completed += len(data)
                    if progress_callback:
                        progress_callback(completed, total)
                self._check_cancel(cancel_event)
                self._session._request("put_end", transfer_id=transfer_id)
                published = True
            finally:
                if not published and not self._session.closed:
                    try:
                        self._session._request("put_abort", transfer_id=transfer_id)
                    except RemoteError as exc:
                        if exc.code != "unknown_transfer":
                            raise

    def download(
        self,
        source: RemotePath,
        destination: LocalPath | BinaryIO,
        *,
        progress_callback: Progress | None = None,
        cancel_event: threading.Event | None = None,
    ) -> None:
        path = _path(source)
        result: list[_Download] = []

        def prepare(header: Header) -> None:
            download = _Download(header)
            self._session._downloads[download.transfer_id] = download
            result.append(download)

        with self._session._file_operation, ExitStack() as stack:
            self._check_cancel(cancel_event)
            self._session._request("get", path=path, prepare=prepare)
            download = result[0]
            finished = False
            try:
                target = (
                    stack.enter_context(open(destination, "wb"))
                    if isinstance(destination, (str, os.PathLike))
                    else destination
                )
                completed = 0
                if progress_callback:
                    progress_callback(0, download.size)
                with io.BufferedReader(download.pipe) as stream:
                    while True:
                        self._check_cancel(cancel_event)
                        data = stream.read1(CHUNK_SIZE)
                        if not data:
                            break
                        view = memoryview(data)
                        while view:
                            written = target.write(view)
                            if not written:
                                raise OSError("Download destination did not accept bytes")
                            view = view[written:]
                        completed += len(data)
                        if progress_callback:
                            progress_callback(completed, download.size)
                finished = True
            finally:
                if not finished:
                    download.pipe.discard()
                    if not self._session.closed:
                        self._session._request("get_abort", transfer_id=download.transfer_id)
                    # Keep routing already queued file events until file_end.


def connect(
    host: str,
    *,
    user: str | None = None,
    port: int | None = None,
    agent_python: str = "python3",
    timeout: float = 15,
    credential_provider: Callable[[str], str | None] | None = None,
) -> Session:
    """Connect using system OpenSSH and known host keys.

    With a credential provider, call it on the connecting thread with OpenSSH's
    prompt from the SSH process started for the destination. Returning None
    cancels startup. Time spent in the provider does not count toward the
    connection timeout. Jump hosts use their own OpenSSH configuration.
    """
    if not host or host.startswith("-") or "\0" in host:
        raise ValueError("Invalid SSH host")
    if not agent_python or "\0" in agent_python:
        raise ValueError("Invalid agent interpreter")
    if port is not None and (type(port) is not int or not 1 <= port <= 65535):
        raise ValueError("Invalid SSH port")
    command = ["ssh", "-T", "-o", "StrictHostKeyChecking=yes"]
    if credential_provider is None:
        command += ["-o", "BatchMode=yes"]
    else:
        command += ["-o", "BatchMode=no", "-o", "KbdInteractiveAuthentication=no"]
    if user is not None:
        command += ["-l", user]
    if port is not None:
        command += ["-p", str(port)]
    command += ["--", host, shlex.join([agent_python, "-u", "-c", _LOADER])]
    with ExitStack() as stack:
        env = None
        if credential_provider is not None:
            listener, env = stack.enter_context(askpass_server())
            token = env["MINNY_ASKPASS_TOKEN"]
        process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            env=env,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        if credential_provider is None:
            return Session(process, timeout=timeout)

        rejected_prompt = False

        def record_pid_mismatch() -> None:
            nonlocal rejected_prompt
            rejected_prompt = True

        def wait(hello: Future[Header], startup_timeout: float) -> Header:
            return wait_with_askpass(
                hello,
                startup_timeout,
                listener,
                process.pid,
                prompt_handlers,
                token,
                on_pid_mismatch=record_pid_mismatch,
            )

        prompt_handlers = {"": credential_provider}
        try:
            return Session(process, timeout=timeout, _wait_for_hello=wait)
        except (ConnectionLost, OperationTimeout) as exc:
            if not rejected_prompt:
                raise
            raise type(exc)(
                f"{exc}\n"
                "Minny rejected an SSH prompt from another process. "
                "This can happen when a jump host asks for a password "
                "or host-key confirmation."
            ) from exc
