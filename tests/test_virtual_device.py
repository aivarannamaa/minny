import ast
import os
import select
import shutil
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
import serial

from minny.target import ProperTargetManager, create_target_manager

RAW_PROMPT = b"raw REPL; CTRL-B to exit\r\n>"
pytestmark = pytest.mark.skipif(
    sys.platform not in {"darwin", "linux"} or shutil.which("micropython") is None,
    reason="requires Unix MicroPython and POSIX PTYs",
)


def device_command(home, *args):
    # Isolate ~/.minny paths without touching the user's registrations or
    # changing HOME for MicroPython, uv, or other subprocesses.
    return [
        sys.executable,
        "-c",
        (
            "import runpy, sys\n"
            "from pathlib import Path\n"
            "from unittest.mock import patch\n"
            "home = Path(sys.argv.pop(1))\n"
            "sys.argv[0] = 'minny.virtual_device'\n"
            "with patch.object(Path, 'home', return_value=home):\n"
            "    runpy.run_module('minny.virtual_device', run_name='__main__', alter_sys=True)\n"
        ),
        str(home),
        *args,
    ]


@contextmanager
def device(home, *args):
    proc = subprocess.Popen(
        device_command(home, *args),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    assert proc.stdout is not None
    try:
        output = b""
        deadline = time.monotonic() + 10
        while output.count(b"\n") < 3:
            remaining = deadline - time.monotonic()
            assert remaining > 0 and select.select([proc.stdout], [], [], remaining)[0], output
            chunk = os.read(proc.stdout.fileno(), 4096)
            assert chunk, output
            output += chunk
        lines = output.decode().splitlines()
        port = lines[0].removeprefix("Serial port: ")
        root = Path(lines[1].removeprefix("Filesystem: "))
        yield proc, port, root
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
        try:
            rest, _ = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise
        assert proc.returncode == 0, rest


def read_until(connection, suffix):
    output = connection.read_until(suffix)
    assert output.endswith(suffix), output
    return output


def execute(connection, source):
    connection.write(source.encode() + b"\x04")
    return read_until(connection, b"\x04\x04>")


def fetch_unique_id(connection):
    output = execute(connection, "from machine import unique_id; print(unique_id())")
    result = ast.literal_eval(output[2:].split(b"\x04", 1)[0].decode())
    assert isinstance(result, bytes) and result
    return result


def test_startup_files_share_globals_and_follow_repl_reset_mode(tmp_path):
    root = tmp_path / "fs"
    root.mkdir()
    (root / "boot.py").write_text(
        "with open('/startup.log', 'a') as log:\n    log.write('boot\\n')\nboot_value = 40\n"
    )
    (root / "main.py").write_text(
        "with open('/startup.log', 'a') as log:\n    log.write('main\\n')\n"
        "main_value = boot_value + 2\nprint('MAIN_STARTED')\n"
    )
    with (
        device(tmp_path, "--fs", str(root)) as (_, port, _),
        serial.Serial(port, timeout=5) as connection,
    ):
        # Opening a serial port can discard initial output; request a prompt explicitly.
        connection.write(b"\x02")
        read_until(connection, b">>> ")
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        assert b"OK40 42" in execute(connection, "print(boot_value, main_value)")
        assert (root / "startup.log").read_text() == "boot\nmain\n"

        connection.write(b"\x04")
        read_until(connection, RAW_PROMPT)
        assert b"OK40 False" in execute(connection, "print(boot_value, 'main_value' in globals())")
        assert (root / "startup.log").read_text() == "boot\nmain\nboot\n"

        connection.write(b"\x02")
        read_until(connection, b">>> ")
        connection.write(b"\x04")
        assert b"MAIN_STARTED" in read_until(connection, b">>> ")
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        assert b"OK42" in execute(connection, "print(main_value)")
        assert (root / "startup.log").read_text() == "boot\nmain\nboot\nboot\nmain\n"


@pytest.mark.parametrize("filename", ["boot.py", "main.py"])
def test_running_startup_file_can_be_interrupted(tmp_path, filename):
    root = tmp_path / "fs"
    root.mkdir()
    (root / filename).write_text("print('STARTUP_RUNNING')\nwhile True: pass\n")
    with (
        device(tmp_path, "--fs", str(root)) as (proc, port, _),
        serial.Serial(port, timeout=5) as connection,
    ):
        # Reset into the long-running script after connecting, so its output is observable.
        connection.write(b"\x03")
        read_until(connection, b">>> ")
        connection.write(b"\x04")
        read_until(connection, b"STARTUP_RUNNING\r\n")
        connection.write(b"\x03")
        assert b"KeyboardInterrupt" in read_until(connection, b">>> ")
        assert proc.poll() is None
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        assert b"OK42" in execute(connection, "print(6 * 7)")


@pytest.mark.parametrize("filename", ["boot.py", "main.py"])
def test_startup_exception_returns_to_repl(tmp_path, filename):
    root = tmp_path / "fs"
    root.mkdir()
    (root / filename).write_text("raise ValueError('startup failed')\n")
    if filename == "boot.py":
        (root / "main.py").write_text("open('/main-ran', 'w').close()\n")
    with (
        device(tmp_path, "--fs", str(root)) as (_, port, _),
        serial.Serial(port, timeout=5) as connection,
    ):
        connection.write(b"\x02")
        read_until(connection, b">>> ")
        connection.write(b"\x04")
        output = read_until(connection, b">>> ")
        assert b"ValueError: startup failed" in output
        assert filename.encode() in output
        assert not (root / "main-ran").exists()
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        assert b"OK42" in execute(connection, "print(6 * 7)")


def test_machine_extension_and_filesystem_identity(tmp_path):
    root = tmp_path / "fs"
    alias = tmp_path / "alias"
    alias.symlink_to(root, target_is_directory=True)
    ids = []
    for location in (root, root, alias, tmp_path / "other-fs"):
        with (
            device(tmp_path, "--fs", str(location)) as (_, port, _),
            serial.Serial(port, timeout=5) as connection,
        ):
            connection.write(b"\x01")
            read_until(connection, RAW_PROMPT)
            device_id = fetch_unique_id(connection)
            ids.append(device_id)
            assert b"OKTrue True" in execute(
                connection,
                "import machine; print(callable(machine.idle), callable(machine.soft_reset))",
            )
            # The extension needs no files in the device filesystem and survives reset.
            assert b"OK['lib']" in execute(connection, "import os; print(os.listdir('/'))")
            execute(connection, "import os; os.rmdir('/lib')")
            connection.write(b"\x04")
            read_until(connection, RAW_PROMPT)
            assert fetch_unique_id(connection) == device_id
    assert ids[0] == ids[1] == ids[2]
    assert ids[3] != ids[0]


def test_target_manager_can_fetch_virtual_board_id(tmp_path):
    with device(tmp_path) as (_, port, _):
        target = create_target_manager(port=port, minny_cache_dir=str(tmp_path / "cache"))
        assert isinstance(target, ProperTargetManager)
        try:
            assert bytes.fromhex(target.get_device_id())
        finally:
            target.get_connection().close()


def test_target_manager_can_close_repl_transfers_with_missing_temporary_globals(tmp_path):
    with device(tmp_path) as (_, port, _):
        target = create_target_manager(port=port, minny_cache_dir=str(tmp_path / "cache"))
        assert isinstance(target, ProperTargetManager)
        try:
            contents = b"hello\n"
            target.write_file("/hello.txt", contents)
            assert target.read_file("/hello.txt") == contents
        finally:
            target.get_connection().close()


def test_friendly_repl_results_return_to_start_of_line(tmp_path):
    with device(tmp_path) as (_, port, _), serial.Serial(port, timeout=5) as connection:
        connection.write(b"\x02")
        read_until(connection, b">>> ")
        for expression, result in [(b"34+33", b"67"), (b"2345+123", b"2468")]:
            connection.write(expression + b"\r")
            assert read_until(connection, b">>> ") == (expression + b"\r\n" + result + b"\r\n>>> ")


def test_serial_repl_reset_interrupt_reconnect_and_cleanup(tmp_path):
    sentinel = tmp_path / "outside.txt"
    sentinel.write_text("outside the virtual device")
    home = tmp_path / "home"
    with device(home) as (proc, port, root):
        assert Path(port).is_symlink()
        assert Path(port).parent == home / ".minny" / "virtual-devices"
        assert Path(port).name == str(Path(port).readlink().relative_to("/dev")).replace("/", "-")
        assert root == home / ".minny" / "virtual-fs"
        with serial.Serial(port, timeout=5, write_timeout=5) as connection:
            connection.write(b"\x01")
            read_until(connection, RAW_PROMPT)
            output = execute(connection, "import os; print(os.getcwd(), os.listdir('/'))")
            assert b"OK/ ['lib']" in output
            assert b"1" in execute(
                connection, "f=open('/probe', 'w'); print(f.write('x')); f.close()"
            )
            assert (root / "probe").read_text() == "x"
            execute(connection, "secret=123; import os; os.chdir('/lib')")
            connection.write(b"\x04")
            assert b"MPY: soft reboot" in read_until(connection, RAW_PROMPT)
            output = execute(
                connection,
                "import os; print(os.getcwd(), 'secret' in globals(), open('/probe').read())",
            )
            assert b"OK/ False x" in output

            connection.write(b"while True: pass\x04")
            read_until(connection, b"OK")
            # Give the interpreter time to install its SIGINT handler and start running.
            time.sleep(0.1)
            connection.write(b"\x03")
            assert b"KeyboardInterrupt" in read_until(connection, b"\x04>")
            assert proc.poll() is None
            connection.write(b"\x02")
            read_until(connection, b">>> ")
            connection.write(b"\x04")
            assert b"MPY: soft reboot" in read_until(connection, b">>> ")

        with serial.Serial(port, timeout=5, write_timeout=5) as connection:
            connection.write(b"\x01")
            read_until(connection, RAW_PROMPT)
            assert b"OK42" in execute(connection, "print(6 * 7)")
            # Shutdown must remain responsive even when unread output fills the PTYs.
            connection.write(b"while True: print('x' * 1000)\x04")
            read_until(connection, b"OK")
        assert sentinel.read_text() == "outside the virtual device"
    assert (root / "probe").read_text() == "x"
    assert not Path(port).is_symlink()


def test_filesystem_persists_across_launcher_sessions(tmp_path):
    root = tmp_path / "custom-fs"
    with (
        device(tmp_path, "--fs", str(root)) as (_, port, actual_root),
        serial.Serial(port, timeout=5) as connection,
    ):
        assert actual_root == root
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        execute(connection, "f=open('/saved', 'w'); f.write('persisted'); f.close()")
    assert (root / "saved").read_text() == "persisted"
    with (
        device(tmp_path, "--fs", str(root)) as (_, port, _),
        serial.Serial(port, timeout=5) as connection,
    ):
        connection.write(b"\x01")
        read_until(connection, RAW_PROMPT)
        assert b"persisted" in execute(connection, "print(open('/saved').read())")
    assert not Path(port).is_symlink()


def test_concurrent_devices_have_independent_links_and_vms(tmp_path):
    with device(tmp_path) as (_, port, root):
        with device(tmp_path) as (_, other_port, other_root):
            assert port != other_port
            assert root == other_root
            assert Path(port).readlink() != Path(other_port).readlink()
            with (
                serial.Serial(port, timeout=5) as connection,
                serial.Serial(other_port, timeout=5) as other_connection,
            ):
                for client in (connection, other_connection):
                    client.write(b"\x01")
                    read_until(client, RAW_PROMPT)
                execute(connection, "secret=123")
                assert b"False" in execute(other_connection, "print('secret' in globals())")
        assert not Path(other_port).is_symlink()
        assert Path(port).is_symlink()
        with serial.Serial(port, timeout=5) as connection:
            connection.write(b"\x01")
            read_until(connection, RAW_PROMPT)
            assert b"OK42" in execute(connection, "print(6 * 7)")
    assert not Path(port).is_symlink()
    assert list((tmp_path / ".minny" / "virtual-devices").iterdir()) == []


def test_registration_directory_does_not_overwrite_regular_file(tmp_path):
    devices_dir = tmp_path / ".minny" / "virtual-devices"
    devices_dir.parent.mkdir()
    devices_dir.write_text("keep this file")
    result = subprocess.run(device_command(tmp_path), capture_output=True, timeout=10, check=False)
    assert result.returncode == 1
    assert devices_dir.read_text() == "keep this file"
