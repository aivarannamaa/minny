"""Serve local askpass requests while the SSH connection starts."""

import json
import os
import secrets
import socket
import subprocess
import sys
from collections.abc import Callable, Generator, Mapping
from concurrent.futures import Future
from contextlib import contextmanager
from pathlib import Path
from sysconfig import get_platform
from time import monotonic
from typing import TypeVar

_HELPER_PATH: Path = Path(__file__).resolve().with_name("_askpass.py")
_PROMPT_LIMIT: int = 64 * 1024
_REPLY_LIMIT: int = 1023
_REQUEST_TIMEOUT: float = 1.0
_T = TypeVar("_T")


class AuthenticationCancelled(ConnectionError):
    """The caller cancelled an OpenSSH credential prompt."""


@contextmanager
def askpass_server() -> Generator[tuple[socket.socket, dict[str, str]]]:
    env = os.environ.copy()
    env.pop("SSH_ASKPASS_PROMPT", None)
    env["SSH_ASKPASS_REQUIRE"] = "force"
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        if sys.platform == "win32":
            env.update(_windows_launcher_environment())
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            launcher = _HELPER_PATH.with_name("_askpass.sh")
            if not os.access(launcher, os.X_OK):
                raise PermissionError(
                    f"Minny's Unix askpass launcher is not executable: {launcher}"
                )
            env.update(
                SSH_ASKPASS=str(launcher),
                MINNY_ASKPASS_PYTHON=sys.executable,
            )

        listener.bind(("127.0.0.1", 0))
        listener.listen()
        env.update(
            MINNY_ASKPASS_ENDPOINT=str(listener.getsockname()[1]),
            MINNY_ASKPASS_TOKEN=secrets.token_hex(32),
        )
        yield listener, env


def _windows_launcher_environment() -> dict[str, str]:
    platform = get_platform()
    architecture = {"win-amd64": "x64", "win-arm64": "arm64"}.get(platform)
    if architecture is None:
        raise OSError(f"Minny's Windows askpass launcher does not support {platform}")

    launcher = _HELPER_PATH.with_name(f"_askpass-{architecture}.exe")
    if not launcher.is_file():
        raise OSError(f"Minny's Windows askpass launcher is missing: {launcher}")

    # Skip the venv redirector so ssh.exe is the Python helper's grandparent.
    base_python = getattr(sys, "_base_executable", None) or sys.executable
    pythonw = Path(base_python).with_name("pythonw.exe")
    if not pythonw.is_file():
        raise OSError(f"Cannot find the windowless Python interpreter at {pythonw}")

    return {
        "SSH_ASKPASS": str(launcher),
        "MINNY_ASKPASS_PYTHON": str(pythonw),
        "MINNY_ASKPASS_COMMAND_LINE": subprocess.list2cmdline(
            [str(pythonw), "-I", str(_HELPER_PATH)]
        ),
    }


def _read_request(peer: socket.socket, deadline: float) -> bytearray:
    request = bytearray()
    while len(request) < _PROMPT_LIMIT:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Askpass request timed out")
        peer.settimeout(remaining)
        chunk = peer.recv(min(4096, _PROMPT_LIMIT - len(request)))
        if not chunk:
            break
        request.extend(chunk)
        if b"\n" in chunk:
            return request.partition(b"\n")[0]
    raise ValueError("Incomplete askpass request")


def wait_with_askpass(
    hello: Future[_T],
    timeout: float,
    listener: socket.socket,
    ssh_pid: int,
    prompt_handlers: Mapping[str, Callable[[str], str | None]],
    token: str,
    *,
    on_pid_mismatch: Callable[[], None] | None = None,
) -> _T:
    deadline = monotonic() + timeout
    while not hello.done():
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        listener.settimeout(min(0.05, remaining))
        try:
            peer, _ = listener.accept()
        except TimeoutError:
            continue
        with peer:
            try:
                request = _read_request(peer, min(deadline, monotonic() + _REQUEST_TIMEOUT))
                pid, hint, prompt, supplied_token = json.loads(request)
            except (OSError, ValueError, TypeError):
                continue
            if (
                type(pid) is not int
                or not isinstance(hint, str)
                or not isinstance(prompt, str)
                or not isinstance(supplied_token, str)
                or not supplied_token.isascii()
                or not secrets.compare_digest(token, supplied_token)
            ):
                continue
            if pid != ssh_pid:
                if on_pid_mismatch is not None:
                    on_pid_mismatch()
                continue

            handler = prompt_handlers.get(hint)
            if handler is None:
                continue

            started = monotonic()
            reply = handler(prompt)
            deadline += monotonic() - started
            if hint == "none":
                continue
            if reply is None:
                raise AuthenticationCancelled("SSH authentication cancelled")
            encoded = reply.encode("utf-8")
            if len(encoded) > _REPLY_LIMIT or any(c in encoded for c in (b"\r", b"\n", b"\0")):
                raise ValueError("Reply cannot be passed to OpenSSH")
            peer.settimeout(max(0, deadline - monotonic()))
            peer.sendall(encoded + b"\n")
    return hello.result(0)
