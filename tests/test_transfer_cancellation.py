import io
import struct
import threading
from types import SimpleNamespace

import pytest
from tutils import TrackedDirTargetManager

from minny import TransferCancelled
from minny.bare_metal_target import BareMetalTargetManager
from minny.common import ManagementError
from minny.connection import MicroPythonConnection


def test_cancelled_directory_write_invalidates_tracking(tmp_path):
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    path = str(target_dir / "file")
    cache_dir = str(tmp_path / "cache")
    target = TrackedDirTargetManager(str(target_dir), cache_dir)
    target.write_file(path, b"old contents")
    data = b"x" * 8192
    cancel_event = threading.Event()

    def progress_callback(written: int, total: int) -> None:
        if written:
            cancel_event.set()

    with pytest.raises(TransferCancelled):
        target.write_file_ex(
            path, io.BytesIO(data), len(data), progress_callback, cancel_event=cancel_event
        )

    assert (target_dir / "file").read_bytes() == data[:4096]
    reopened = TrackedDirTargetManager(str(target_dir), cache_dir)
    assert reopened.tracker.get_tracked_file_info(path) is None

    with pytest.raises(TransferCancelled):
        target.write_file_ex(path, io.BytesIO(b""), 0, progress_callback, cancel_event=cancel_event)
    assert (target_dir / "file").read_bytes() == data[:4096]


def test_new_file_restores_tracked_parent_only_after_success(tmp_path):
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    cache_dir = str(tmp_path / "cache")
    target = TrackedDirTargetManager(str(target_dir), cache_dir)
    target.write_file(str(target_dir / "existing"), b"old contents")
    original_directory = target.get_directory_info(str(target_dir))
    target.tracker.record_directory(str(target_dir), original_directory)

    target.write_file(str(target_dir / "new"), b"new contents")
    reopened = TrackedDirTargetManager(str(target_dir), cache_dir)
    assert reopened.tracker.get_tracked_directory_info(str(target_dir)) == {
        **original_directory,
        "new": "file",
    }

    def fail_after_first_block(written, total):
        if written:
            raise OSError("Local read failed")

    data = b"x" * 8192
    path = str(target_dir / "incomplete")
    with pytest.raises(OSError, match="Local read failed"):
        target.write_file_ex(path, io.BytesIO(data), len(data), fail_after_first_block)

    reopened = TrackedDirTargetManager(str(target_dir), cache_dir)
    assert reopened.tracker.get_tracked_directory_info(str(target_dir)) is None
    assert reopened.tracker.get_tracked_file_info(path) is None


@pytest.mark.parametrize("failure", ["device", "connection", "close"])
def test_repl_write_reports_original_failure(monkeypatch, failure):
    target = BareMetalTargetManager.__new__(BareMetalTargetManager)
    messages = []
    close_attempts = []
    blocks = 0

    def execute(script, *, capture_output, require_helper=True):
        nonlocal blocks
        if script.startswith("__W("):
            blocks += 1
            if blocks == 2:
                if failure == "device":
                    return "", "OSError: ENOSPC"
                if failure == "connection":
                    raise ConnectionError("Connection lost mid-exchange")
        elif "__thonny_fp.close()" in script:
            close_attempts.append(script)
            return "", "OSError: flush failed"
        return "", ""

    monkeypatch.setattr(target, "_should_hexlify", lambda path: False)
    monkeypatch.setattr(target, "_using_simplified_micropython", lambda: True)
    monkeypatch.setattr(target, "_get_file_operation_block_size", lambda: 4)
    monkeypatch.setattr(target, "_execute", execute)
    monkeypatch.setattr(target, "_evaluate", lambda expr: 8)
    monkeypatch.setattr(target, "_show_error", messages.append)

    expected = {
        "device": (OSError, "Could not complete file writing"),
        "connection": (ConnectionError, "Connection lost mid-exchange"),
        "close": (ManagementError, "Command output was not empty"),
    }
    error_type, message = expected[failure]
    with pytest.raises(error_type, match=message):
        target._write_file_via_repl("/file", io.BytesIO(b"12345678"), 8, lambda *_: None)

    if failure == "device":
        assert any("free space" in message for message in messages)
    assert len(close_attempts) == (0 if failure == "connection" else 1)


def test_cancellable_repl_transfers_close_the_remote_file(tmp_path, monkeypatch):
    target = BareMetalTargetManager.__new__(BareMetalTargetManager)
    target._read_only_filesystem = False
    path = tmp_path / "file"
    path.write_bytes(b"abcdefgh")
    opened_files = []

    def remote_open(name, mode):
        fp = open(name, mode)  # noqa: SIM115 - the device script owns the file
        opened_files.append(fp)
        return fp

    namespace = {"__minny_helper": SimpleNamespace(builtins=SimpleNamespace(open=remote_open))}

    def execute(script, *, capture_output=True):
        exec(script, namespace)  # noqa: S102 - execute Minny's generated device script
        return "", ""

    monkeypatch.setattr(target, "_connected_over_webrepl", lambda: False)
    monkeypatch.setattr(target, "_should_hexlify", lambda path: False)
    monkeypatch.setattr(target, "_using_simplified_micropython", lambda: True)
    monkeypatch.setattr(target, "_get_file_operation_block_size", lambda: 4)
    monkeypatch.setattr(target, "_get_file_size", lambda path: 8)
    monkeypatch.setattr(target, "_execute", execute)
    monkeypatch.setattr(target, "_execute_without_output", execute)
    monkeypatch.setattr(target, "_evaluate", lambda expr: eval(expr, namespace))

    cancel_event = threading.Event()

    def progress_callback(completed: int, total: int) -> None:
        if completed:
            cancel_event.set()

    received = io.BytesIO()
    with pytest.raises(TransferCancelled):
        target.read_file_ex(str(path), received, progress_callback, cancel_event=cancel_event)
    assert received.getvalue() == b"abcd"
    assert opened_files[-1].closed

    cancel_event.clear()
    with pytest.raises(TransferCancelled):
        target._raw_write_file_ex(
            str(path), io.BytesIO(b"12345678"), 8, progress_callback, cancel_event=cancel_event
        )
    assert path.read_bytes() == b"1234"
    assert opened_files[-1].closed
    assert "__thonny_fp" not in namespace


def test_webrepl_cancellation_between_files(monkeypatch):
    target = BareMetalTargetManager.__new__(BareMetalTargetManager)
    ok = struct.pack("<2sH", b"WB", 0)
    download = b"abcdefgh"
    replies = io.BytesIO(ok + b"\x04\x00abcd\x04\x00efgh\x00\x00" + ok + ok + ok)
    modes = []
    writes = []
    monkeypatch.setattr(target, "_connected_over_webrepl", lambda: True)
    monkeypatch.setattr(target, "_get_file_size", lambda path: len(download))
    monkeypatch.setattr(target, "_write", writes.append)
    target._connection = MicroPythonConnection()
    monkeypatch.setattr(target._connection, "read", replies.read)
    monkeypatch.setattr(target._connection, "set_text_mode", modes.append)

    cancel_event = threading.Event()

    def progress_callback(completed: int, total: int) -> None:
        if completed:
            cancel_event.set()

    received = io.BytesIO()
    assert target.read_file_ex(
        "/file", received, progress_callback, cancel_event=cancel_event
    ) == len(download)
    assert received.getvalue() == download
    assert cancel_event.is_set()
    with pytest.raises(TransferCancelled):
        target.read_file_ex("/next", io.BytesIO(), progress_callback, cancel_event=cancel_event)
    assert modes == [False, True]

    cancel_event.clear()
    writes.clear()
    upload = b"x" * 2048
    assert target._raw_write_file_ex(
        "/file", io.BytesIO(upload), len(upload), progress_callback, cancel_event=cancel_event
    ) == len(upload)
    assert b"".join(writes[2:]) == upload
    assert cancel_event.is_set()
    with pytest.raises(TransferCancelled):
        target._raw_write_file_ex(
            "/next", io.BytesIO(upload), len(upload), progress_callback, cancel_event=cancel_event
        )
    assert modes == [False, True, False, True]
    assert replies.read() == b""
