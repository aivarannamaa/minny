"""Forward one OpenSSH askpass request and deliver any reply."""

import json
import os
import socket
import sys

# Match the socket protocol limits in _askpass_server.py.
_PROMPT_LIMIT: int = 64 * 1024
_REPLY_LIMIT: int = 1023


def _windows_parent_pid(pid: int) -> int | None:
    import ctypes
    from ctypes import wintypes

    class ProcessEntry(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", wintypes.LONG),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    load_dll = getattr(ctypes, "WinDLL", None)
    if load_dll is None:
        return None
    kernel32 = load_dll("kernel32")
    snapshot_fn = kernel32.CreateToolhelp32Snapshot
    snapshot_fn.argtypes = [wintypes.DWORD, wintypes.DWORD]
    snapshot_fn.restype = wintypes.HANDLE
    first = kernel32.Process32FirstW
    next_entry = kernel32.Process32NextW
    for function in (first, next_entry):
        function.argtypes = [wintypes.HANDLE, ctypes.POINTER(ProcessEntry)]
        function.restype = wintypes.BOOL
    close = kernel32.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL

    snapshot = snapshot_fn(0x00000002, 0)  # TH32CS_SNAPPROCESS
    if snapshot == ctypes.c_void_p(-1).value:
        return None
    try:
        entry = ProcessEntry()
        entry.dwSize = ctypes.sizeof(entry)
        found = first(snapshot, ctypes.byref(entry))
        while found:
            if entry.th32ProcessID == pid:
                return entry.th32ParentProcessID
            found = next_entry(snapshot, ctypes.byref(entry))
        return None
    finally:
        close(snapshot)


def main() -> int:
    if len(sys.argv) != 2:
        return 1
    hint = os.environ.get("SSH_ASKPASS_PROMPT", "")
    if hint != "none" and sys.stdout is None:
        return 1
    try:
        port = int(os.environ["MINNY_ASKPASS_ENDPOINT"])
        token = os.environ["MINNY_ASKPASS_TOKEN"]
        pid = os.getppid()
        if sys.platform == "win32":
            # The bundled wrapper sits between ssh.exe and pythonw.exe.
            pid = _windows_parent_pid(pid)
            if pid is None:
                return 1
        with socket.create_connection(("127.0.0.1", port)) as peer:
            request = json.dumps([pid, hint, sys.argv[1], token]).encode("ascii") + b"\n"
            if len(request) >= _PROMPT_LIMIT:
                return 1
            peer.sendall(request)
            if hint == "none":
                return 0
            with peer.makefile("rb") as stream:
                reply = stream.readline(_REPLY_LIMIT + 1)
        if not reply.endswith(b"\n"):
            return 1
        sys.stdout.buffer.write(reply)
        sys.stdout.buffer.flush()
    except (KeyError, OSError, ValueError):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
