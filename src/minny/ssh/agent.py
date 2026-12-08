"""Self-contained remote agent. Run with Python 3.9+ on a POSIX target.

Only stdin/stdout carry protocol frames; diagnostics belong on stderr.
See ADR 015 for the SSH and agent design.
"""

from __future__ import annotations

import collections
import errno
import json
import os
import selectors
import shutil
import signal
import stat
import struct
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Mapping
from typing import IO, TYPE_CHECKING, Any, Literal, Protocol, TypedDict, Union

if TYPE_CHECKING:
    from typing import TypeAlias

VERSION: int = 1
CHUNK_SIZE: int = 64 * 1024
MAX_HEADER: int = 16 * 1024
OUTPUT_LIMIT: int = 1024 * 1024
STDIN_WINDOW: int = 64 * 1024


# Headers contain heterogeneous JSON values, validated by the request handlers.
Header: TypeAlias = dict[str, Any]
Frame: TypeAlias = tuple[Header, bytes]
IOInterests: TypeAlias = dict[Union[int, IO[bytes]], tuple[int, str]]


class UploadState(TypedDict):
    file: IO[bytes]
    staged: str
    path: str
    mode: int


class ChildState(TypedDict):
    proc: subprocess.Popen[bytes]
    stdin: IO[bytes]
    stdout: IO[bytes]
    stderr: IO[bytes]
    run_id: str
    input: bytearray
    eof: bool
    group_stopped: bool


class ProtocolError(Exception):
    """The peer sent an invalid frame or handshake."""


class DirectoryIterator(Protocol):
    def __next__(self) -> os.DirEntry[str]: ...

    def close(self) -> None: ...


class RequestError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def encode_frame(header: Header, payload: bytes = b"") -> bytes:
    header = dict(header, payload_size=len(payload))
    encoded = json.dumps(header, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > MAX_HEADER or len(payload) > CHUNK_SIZE:
        raise ProtocolError("Frame exceeds protocol limits")
    return struct.pack("!I", len(encoded)) + encoded + payload


class FrameReader:
    def __init__(self) -> None:
        self.buffer = bytearray()
        self.header: Header | None = None

    def feed(self, data: bytes) -> None:
        self.buffer.extend(data)

    def pop(self) -> Frame | None:
        if self.header is None:
            if len(self.buffer) < 4:
                return None
            size = struct.unpack("!I", self.buffer[:4])[0]
            if not 1 <= size <= MAX_HEADER:
                raise ProtocolError("Invalid header length")
            if len(self.buffer) < 4 + size:
                return None
            try:
                header = json.loads(self.buffer[4 : 4 + size])
            except (ValueError, RecursionError) as exc:
                raise ProtocolError("Invalid JSON header") from exc
            if not isinstance(header, dict):
                raise ProtocolError("Header must be an object")
            payload_size = header.get("payload_size", 0)
            if type(payload_size) is not int or not 0 <= payload_size <= CHUNK_SIZE:
                raise ProtocolError("Invalid payload size")
            self.header = header
            del self.buffer[: 4 + size]
        size = self.header.get("payload_size", 0)
        if len(self.buffer) < size:
            return None
        payload = bytes(self.buffer[:size])
        del self.buffer[:size]
        header, self.header = self.header, None
        return header, payload


class Agent:
    def __init__(self) -> None:
        self.selector = selectors.DefaultSelector()
        self.output: collections.deque[memoryview] = collections.deque()
        self.output_size = 0
        self.uploads: dict[str, UploadState] = {}
        self.downloads: dict[str, IO[bytes]] = {}
        self.listings: dict[str, DirectoryIterator] = {}
        self.child: ChildState | None = None
        self.handshake_complete = False
        self.closing = False
        os.set_blocking(0, False)
        os.set_blocking(1, False)

    def queue(self, header: Header, payload: bytes = b"") -> None:
        frame = encode_frame(header, payload)
        self.output.append(memoryview(frame))
        self.output_size += len(frame)

    def reply(self, request_id: str, **values: Any) -> None:
        self.queue(dict(type="response", id=request_id, status="ok", **values))

    def event(self, event_name: str, payload: bytes = b"", **values: Any) -> None:
        self.queue(dict(type="event", event=event_name, **values), payload)

    def update_selector(self, interests: Mapping[int | IO[bytes], tuple[int, str]]) -> None:
        """Make persistent registrations match the I/O interests."""
        for key in list(self.selector.get_map().values()):
            if key.fileobj not in interests:
                self.selector.unregister(key.fileobj)
        for fileobj, (events, label) in interests.items():
            try:
                key = self.selector.get_key(fileobj)
            except KeyError:
                self.selector.register(fileobj, events, label)
            else:
                if key.events != events or key.data != label:
                    self.selector.modify(fileobj, events, label)

    @staticmethod
    def path(header: Header) -> str:
        path = header.get("path")
        if not isinstance(path, str) or not os.path.isabs(path) or "\0" in path:
            raise RequestError("invalid_request", "path must be an absolute path")
        return path

    def handle(self, header: Header, payload: bytes) -> None:
        """Handle one incoming protocol frame."""
        if not self.handshake_complete:
            if header.get("type") != "hello" or type(header.get("version")) is not int:
                raise ProtocolError("Expected a versioned hello")
            if header["version"] != VERSION or payload:
                raise ProtocolError("Unsupported handshake")
            self.handshake_complete = True
            self.queue(
                {
                    "type": "hello",
                    "version": VERSION,
                    "chunk_size": CHUNK_SIZE,
                    "stdin_window": STDIN_WINDOW,
                    "home": os.path.expanduser("~"),
                    "initial_cwd": os.getcwd(),
                    "platform": sys.platform,
                    "agent_python_version": list(sys.version_info[:3]),
                }
            )
            return

        request_id = header.get("id")
        if header.get("type") != "request" or not isinstance(request_id, str) or not request_id:
            raise ProtocolError("Expected a request with a nonempty string id")
        op = header.get("op")
        try:
            if not isinstance(op, str):
                raise RequestError("invalid_request", "op must be a string")
            if payload and op not in ("put_data", "stdin"):
                raise RequestError("invalid_request", "Unexpected payload")
            handler = {
                "put": self.put,
                "put_data": self.put_data,
                "put_end": self.put_end,
                "put_abort": self.put_abort,
                "get": self.get,
                "stat": self.stat_path,
                "listdir": self.list_directory,
                "mkdir": self.make_directory,
                "rename": self.rename_path,
                "remove": self.remove_path,
                "get_abort": self.abort_download,
                "run": self.run_program,
                "stdin": self.child_input,
                "eof": self.child_eof,
                "interrupt": self.child_signal,
                "kill": self.child_signal,
                "close": self.close_session,
            }.get(op)
            if handler is None:
                raise RequestError("unknown_operation", "Unknown operation")
            handler(header, payload)
        except (RequestError, OSError, ValueError) as exc:
            self.queue(
                {
                    "type": "response",
                    "id": request_id,
                    "status": "error",
                    "code": exc.code if isinstance(exc, RequestError) else "os_error",
                    "message": str(exc),
                    "errno": exc.errno if isinstance(exc, OSError) else None,
                    "filename": exc.filename if isinstance(exc, OSError) else None,
                }
            )

    @staticmethod
    def boolean(header: Header, name: str, default: bool = False) -> bool:
        value = header.get(name, default)
        if type(value) is not bool:
            raise RequestError("invalid_request", name + " must be a boolean")
        return value

    @staticmethod
    def file_info(info: os.stat_result) -> Header:
        mode = info.st_mode
        kind = (
            "file"
            if stat.S_ISREG(mode)
            else "directory"
            if stat.S_ISDIR(mode)
            else "symlink"
            if stat.S_ISLNK(mode)
            else "other"
        )
        return {
            "kind": kind,
            "size": info.st_size,
            "mode": stat.S_IMODE(mode),
            "mtime_ns": info.st_mtime_ns,
        }

    def stat_path(self, header: Header, payload: bytes) -> None:
        info = os.stat(
            self.path(header),
            follow_symlinks=self.boolean(header, "follow_symlinks", True),
        )
        self.reply(header["id"], info=self.file_info(info))

    def list_directory(self, header: Header, payload: bytes) -> None:
        entries = os.scandir(self.path(header))
        transfer_id = uuid.uuid4().hex
        self.listings[transfer_id] = entries
        self.reply(header["id"], transfer_id=transfer_id)

    def make_directory(self, header: Header, payload: bytes) -> None:
        path = self.path(header)
        parents = self.boolean(header, "parents")
        exist_ok = self.boolean(header, "exist_ok")
        if parents:
            os.makedirs(path, exist_ok=exist_ok)
        else:
            try:
                os.mkdir(path)
            except FileExistsError:
                if not exist_ok or not os.path.isdir(path):
                    raise
        self.reply(header["id"])

    def rename_path(self, header: Header, payload: bytes) -> None:
        source = self.path(header)
        destination = self.path({"path": header.get("destination")})
        replace = self.boolean(header, "replace")
        # This preflight is not an atomic no-replace operation.
        if not replace and os.path.lexists(destination):
            raise FileExistsError(errno.EEXIST, "Destination exists", destination)
        os.replace(source, destination)
        self.reply(header["id"])

    def remove_path(self, header: Header, payload: bytes) -> None:
        path = self.path(header)
        recursive = self.boolean(header, "recursive")
        if os.path.isdir(path) and not os.path.islink(path):
            if recursive:
                shutil.rmtree(path)
            else:
                os.rmdir(path)
        else:
            os.unlink(path)
        self.reply(header["id"])

    def abort_download(self, header: Header, payload: bytes) -> None:
        transfer_id = header.get("transfer_id")
        if not isinstance(transfer_id, str):
            raise RequestError("invalid_request", "transfer_id must be a string")
        source = self.downloads.pop(transfer_id, None)
        if source is not None:
            source.close()
            self.event("file_end", transfer_id=transfer_id)
        self.reply(header["id"])

    def put(self, header: Header, payload: bytes) -> None:
        path = self.path(header)
        mode = header.get("mode")
        if mode is not None and (type(mode) is not int or not 0 <= mode <= 0o777):
            raise RequestError("invalid_request", "mode must be between 0 and 0o777")
        if mode is None:
            try:
                existing = os.lstat(path)
                mode = (
                    stat.S_IMODE(existing.st_mode) & 0o777
                    if stat.S_ISREG(existing.st_mode)
                    else 0o644
                )
            except FileNotFoundError:
                mode = 0o644
        fd, staged = tempfile.mkstemp(prefix=".minny-", dir=os.path.dirname(path))
        transfer_id = uuid.uuid4().hex
        self.uploads[transfer_id] = {
            "file": os.fdopen(fd, "wb"),
            "staged": staged,
            "path": path,
            "mode": mode,
        }
        self.reply(header["id"], transfer_id=transfer_id)

    def upload(self, header: Header) -> tuple[str, UploadState]:
        transfer_id = header.get("transfer_id")
        if not isinstance(transfer_id, str) or transfer_id not in self.uploads:
            raise RequestError("unknown_transfer", "No such upload")
        return transfer_id, self.uploads[transfer_id]

    def discard_upload(self, transfer_id: str) -> None:
        upload = self.uploads.pop(transfer_id)
        try:
            upload["file"].close()
        finally:
            try:
                os.unlink(upload["staged"])
            except FileNotFoundError:
                pass

    def put_data(self, header: Header, payload: bytes) -> None:
        transfer_id, upload = self.upload(header)
        try:
            upload["file"].write(payload)
        except OSError:
            self.discard_upload(transfer_id)
            raise
        self.reply(header["id"])

    def put_end(self, header: Header, payload: bytes) -> None:
        transfer_id, upload = self.upload(header)
        try:
            upload["file"].flush()
            os.fchmod(upload["file"].fileno(), upload["mode"])
            upload["file"].close()
            os.replace(upload["staged"], upload["path"])
        finally:
            self.discard_upload(transfer_id)
        self.reply(header["id"])

    def put_abort(self, header: Header, payload: bytes) -> None:
        transfer_id, _ = self.upload(header)
        self.discard_upload(transfer_id)
        self.reply(header["id"])

    def get(self, header: Header, payload: bytes) -> None:
        path = self.path(header)
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise RequestError("not_a_file", "get requires a regular file")
            source = os.fdopen(fd, "rb")
        except BaseException:
            os.close(fd)
            raise
        transfer_id = uuid.uuid4().hex
        self.downloads[transfer_id] = source
        self.reply(header["id"], transfer_id=transfer_id, size=info.st_size)

    def run_program(self, header: Header, payload: bytes) -> None:
        if self.child is not None:
            raise RequestError("busy", "A program is already active")
        argv = header.get("argv")
        cwd = header.get("cwd")
        if (
            not isinstance(argv, list)
            or not argv
            or not all(isinstance(arg, str) and "\0" not in arg for arg in argv)
        ):
            raise RequestError("invalid_request", "argv must be a nonempty list of strings")
        if not isinstance(cwd, str) or not os.path.isabs(cwd) or "\0" in cwd:
            raise RequestError("invalid_request", "cwd must be an absolute path")
        overrides = header.get("env", {})
        if not isinstance(overrides, dict) or not all(
            isinstance(key, str)
            and key
            and "=" not in key
            and "\0" not in key
            and (value is None or isinstance(value, str) and "\0" not in value)
            for key, value in overrides.items()
        ):
            raise RequestError("invalid_request", "env must map variable names to strings or null")
        env = dict(os.environ)
        for key, value in overrides.items():
            if value is None:
                env.pop(key, None)
            else:
                env[key] = value
        proc = subprocess.Popen(
            argv,
            cwd=cwd,
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            bufsize=0,
        )
        # All three streams exist because this process was created with PIPE.
        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            os.set_blocking(stream.fileno(), False)
        run_id = uuid.uuid4().hex
        self.child = {
            "proc": proc,
            "stdin": proc.stdin,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "run_id": run_id,
            "input": bytearray(),
            "eof": False,
            "group_stopped": False,
        }
        self.reply(header["id"], run_id=run_id, stdin_credit=STDIN_WINDOW)

    def active_child(self, header: Header) -> ChildState:
        if self.child is None or header.get("run_id") != self.child["run_id"]:
            raise RequestError("unknown_run", "No such active run")
        return self.child

    def child_input(self, header: Header, payload: bytes) -> None:
        child = self.active_child(header)
        if child["eof"] or child["stdin"].closed:
            raise RequestError("stdin_closed", "Program input is closed")
        if len(child["input"]) + len(payload) > STDIN_WINDOW:
            raise RequestError("flow_control", "Input exceeds available credit")
        child["input"].extend(payload)
        self.reply(header["id"])

    def child_eof(self, header: Header, payload: bytes) -> None:
        child = self.active_child(header)
        child["eof"] = True
        self.reply(header["id"])

    def child_signal(self, header: Header, payload: bytes) -> None:
        child = self.active_child(header)
        try:
            os.killpg(
                child["proc"].pid,
                signal.SIGINT if header["op"] == "interrupt" else signal.SIGKILL,
            )
        except ProcessLookupError:
            pass
        self.reply(header["id"])

    def close_session(self, header: Header, payload: bytes) -> None:
        self.closing = True
        self.release_resources()
        self.reply(header["id"])

    def close_stream(self, stream: IO[bytes]) -> None:
        try:
            self.selector.unregister(stream)
        except KeyError:
            pass
        stream.close()

    def finish_child_input(self) -> None:
        if self.child:
            child = self.child
            stream = child["stdin"]
            if not stream.closed and child["eof"] and not child["input"]:
                self.close_stream(stream)

    def get_io_interests(self) -> IOInterests:
        """Return stream -> (read/write interest, dispatch label), without mutation."""
        interests: IOInterests = {}
        can_buffer_output = self.output_size < OUTPUT_LIMIT
        if not self.closing:
            interests[0] = (selectors.EVENT_READ, "input")
        if self.output:
            interests[1] = (selectors.EVENT_WRITE, "output")
        if self.child:
            child = self.child
            for name, stream in (
                ("stdout", child["stdout"]),
                ("stderr", child["stderr"]),
            ):
                if not stream.closed and can_buffer_output:
                    interests[stream] = (selectors.EVENT_READ, name)
            stream = child["stdin"]
            if not stream.closed and child["input"]:
                interests[stream] = (selectors.EVENT_WRITE, "stdin")
        return interests

    def write_output(self) -> None:
        try:
            written = os.write(1, self.output[0])
        except BlockingIOError:
            return
        self.output_size -= written
        self.output[0] = self.output[0][written:]
        if not self.output[0]:
            self.output.popleft()

    @staticmethod
    def read_input() -> bytes | None:
        """Return incoming bytes, b'' on EOF, or None if not ready."""
        try:
            return os.read(0, CHUNK_SIZE)
        except BlockingIOError:
            return None

    def dispatch_requests(self, reader: FrameReader) -> None:
        """Dispatch buffered requests, including controls when output is backed up."""
        while not self.closing:
            frame = reader.pop()
            if frame is None:
                break
            self.handle(*frame)

    def advance_downloads(self) -> None:
        for transfer_id, source in list(self.downloads.items()):
            if self.output_size >= OUTPUT_LIMIT:
                break
            try:
                data = source.read(CHUNK_SIZE)
            except OSError as exc:
                self.event(
                    "file_error",
                    transfer_id=transfer_id,
                    message=str(exc),
                    errno=exc.errno,
                )
                data = None
            if data:
                self.event("file_data", data, transfer_id=transfer_id)
            else:
                if data is not None:
                    self.event("file_end", transfer_id=transfer_id)
                source.close()
                del self.downloads[transfer_id]
        for transfer_id, entries in list(self.listings.items()):
            for _ in range(32):
                if self.output_size >= OUTPUT_LIMIT:
                    break
                try:
                    entry = next(entries)
                    self.event(
                        "directory_entry",
                        transfer_id=transfer_id,
                        name=entry.name,
                        info=self.file_info(entry.stat(follow_symlinks=False)),
                    )
                except (StopIteration, OSError) as exc:
                    if isinstance(exc, OSError):
                        self.event(
                            "file_error",
                            transfer_id=transfer_id,
                            message=str(exc),
                            errno=exc.errno,
                        )
                    else:
                        self.event("file_end", transfer_id=transfer_id)
                    entries.close()
                    del self.listings[transfer_id]
                    break

    def pump_child(self, name: Literal["stdin", "stdout", "stderr"]) -> None:
        child = self.child
        assert child is not None, "Child I/O requires an active run"
        stream = child[name]
        if name == "stdin":
            try:
                written = os.write(stream.fileno(), child["input"])
            except BlockingIOError:
                return
            except BrokenPipeError:
                child["input"].clear()
                self.close_stream(stream)
                self.event("stdin_closed", run_id=child["run_id"])
            else:
                del child["input"][:written]
                self.event("stdin_credit", run_id=child["run_id"], amount=written)
        else:
            try:
                data = os.read(stream.fileno(), CHUNK_SIZE)
            except BlockingIOError:
                return
            if data:
                self.event(name, data, run_id=child["run_id"])
            else:
                self.close_stream(stream)

    def check_exit(self) -> None:
        if self.child is None:
            return
        child = self.child
        proc = child["proc"]
        code = proc.poll()
        if code is not None and not child["group_stopped"]:
            # Descendants must not keep a completed run's pipes or session alive.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child["group_stopped"] = True
        if code is not None and child["stdout"].closed and child["stderr"].closed:
            if not child["stdin"].closed:
                self.close_stream(child["stdin"])
            self.event("exit", run_id=child["run_id"], returncode=code)
            self.child = None

    def release_resources(self) -> None:
        if self.child:
            child = self.child
            proc = child["proc"]
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            for stream in (child["stdin"], child["stdout"], child["stderr"]):
                if not stream.closed:
                    self.close_stream(stream)
            self.child = None
        for transfer_id in list(self.uploads):
            try:
                self.discard_upload(transfer_id)
            except OSError:
                pass
        for source in self.downloads.values():
            source.close()
        self.downloads.clear()
        for entries in self.listings.values():
            entries.close()
        self.listings.clear()

    def serve(self) -> None:
        reader = FrameReader()
        try:
            while True:
                self.dispatch_requests(reader)
                if self.closing and not self.output:
                    return
                if not self.closing:
                    self.advance_downloads()
                    self.check_exit()
                self.finish_child_input()
                interests = self.get_io_interests()
                self.update_selector(interests)
                # Downloads are regular files, which cannot be registered with
                # epoll/kqueue. Read one bounded chunk per iteration instead.
                timeout = (
                    0
                    if (self.downloads or self.listings)
                    and self.output_size < OUTPUT_LIMIT
                    and not self.closing
                    else 0.05
                )
                for key, _ in self.selector.select(timeout):
                    if key.data == "input":
                        data = self.read_input()
                        if data == b"":
                            return
                        if data is not None:
                            reader.feed(data)
                    elif key.data == "output":
                        self.write_output()
                    else:
                        self.pump_child(key.data)
        finally:
            try:
                self.release_resources()
            finally:
                self.selector.close()


def main() -> int:
    try:
        Agent().serve()
    except (ProtocolError, BrokenPipeError, ConnectionResetError) as exc:
        print("Minny SSH agent: " + str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
