import os.path
import posixpath
import shutil
import textwrap
import time
from abc import ABC, abstractmethod
from logging import Logger, getLogger

from minny.connection import MicroPythonConnection
from minny.dir_target import delete_local_paths
from minny.ssh import Session
from minny.ssh_connection import SshProcessConnection
from minny.target import (
    NORMAL_PROMPT,
    PASTE_SUBMIT_MODE,
    RAW_SUBMIT_MODE,
    WAIT_OR_CRASH_TIMEOUT,
    DirectoryInfo,
    ProperTargetManager,
)

logger: Logger = getLogger(__name__)


class OsTargetManager(ProperTargetManager, ABC):
    def infer_project_base(self) -> None:
        return None

    def __init__(self, interpreter: str, *, submit_mode: str = PASTE_SUBMIT_MODE) -> None:
        self._interpreter = interpreter
        connection = self._create_connection(interpreter, [])
        try:
            super().__init__(
                connection,
                submit_mode=submit_mode,
                write_block_size=None,
                write_block_delay=None,
                uses_local_time=False,
                clean=False,
                interrupt=False,
                cwd=None,
            )
        except BaseException:
            try:
                connection.close()
            except Exception:
                logger.exception("Could not close the MicroPython process after startup failed")
            raise

    def get_dir_sep(self) -> str:
        return os.path.sep

    def _process_until_initial_prompt(self, interrupt: bool) -> None:
        pass

    def _restart_interpreter(self) -> None:
        # TODO
        self._is_prepared = False
        self._sys_path = None
        raise NotImplementedError("TODO")

    def _extract_block_without_splitting_chars(self, source_bytes: bytes) -> bytes:
        return source_bytes

    @abstractmethod
    def _create_connection(
        self, interpreter: str, launch_args: list[str]
    ) -> MicroPythonConnection: ...

    def _tweak_welcome_text(self, original: str) -> str:
        return (
            original.replace("Use Ctrl-D to exit, Ctrl-E for paste mode\n", "").strip()
            + " ("
            + self._interpreter
            + ")\n"
        )

    def _get_helper_code(self) -> str:
        extra = textwrap.dedent(
            """
            # https://github.com/pfalcon/pycopy-lib/blob/master/os/os/__init__.py

            import ffi

            libc = ffi.open(
                "libc.so.6" if sys.platform == "linux" else "libc.dylib"
            )

            @builtins.classmethod
            def check_error(cls, ret):
                if ret == -1:
                    raise cls.builtins.OSError(cls.os.errno())

            _getcwd = libc.func("s", "getcwd", "si")
            @builtins.classmethod
            def getcwd(cls):
                buf = cls.builtins.bytearray(512)
                return cls._getcwd(buf, 512)

            _chdir = libc.func("i", "chdir", "s")
            @builtins.classmethod
            def chdir(cls, dir):
                r = cls._chdir(dir)
                cls.check_error(r)

            _rmdir = libc.func("i", "rmdir", "s")
            @builtins.classmethod
            def rmdir(cls, name):
                e = cls._rmdir(name)
                cls.check_error(e)                                    
            """
        )

        native_methods = """
    if builtins.hasattr(os, "getcwd") and builtins.hasattr(os, "chdir") and builtins.hasattr(os, "rmdir"):
        getcwd = builtins.staticmethod(os.getcwd)
        chdir = builtins.staticmethod(os.chdir)
        rmdir = builtins.staticmethod(os.rmdir)
    else:
"""
        return super()._get_helper_code() + native_methods + textwrap.indent(extra, "        ")

    def _get_epoch_offset(self) -> int:
        try:
            return super()._get_epoch_offset()
        except NotImplementedError:
            return 0

    def _resolve_unknown_epoch(self) -> int:
        return 1970

    def _get_utc_timetuple_from_device(
        self,
    ) -> tuple[int, ...] | str:
        out, err = self._execute("__minny_helper.os.system('date -u +%s')", capture_output=True)
        if err:
            return err

        if not out:
            return "Failed querying device's UTC time"

        try:
            secs = int(out.splitlines()[0].strip())
            return tuple(time.gmtime(secs))
        except Exception as e:
            return str(e)


class LocalOsTargetManager(OsTargetManager):
    def __init__(self, interpreter: str) -> None:
        executable = shutil.which(interpreter)
        if executable is None:
            msg = f"Executable {interpreter!r} not found. Please check your configuration!"
            if not os.path.isabs(interpreter):
                msg += " You may need to provide its absolute path."
            raise ConnectionRefusedError(msg)
        super().__init__(executable)

    def _create_connection(self, interpreter: str, launch_args: list[str]) -> MicroPythonConnection:
        from minny.subprocess_connection import SubprocessConnection

        return SubprocessConnection(interpreter, ["-i"] + launch_args)

    def is_symlink(self, path: str) -> bool:
        return os.path.islink(path if os.path.isabs(path) else os.path.join(self.get_cwd(), path))

    def _raw_delete_recursively(self, paths: list[str]) -> None:
        delete_local_paths(
            [
                path if os.path.isabs(path) else os.path.join(self.get_cwd(), path)
                for path in sorted(paths, key=len, reverse=True)
            ]
        )


class SshOsTargetManager(OsTargetManager):
    """Run Unix MicroPython in a caller-owned SSH session."""

    def __init__(self, session: Session, interpreter: str, *, cwd: str | None = None) -> None:
        self._session = session
        self._launch_cwd = session.info.initial_cwd if cwd is None else cwd
        super().__init__(interpreter, submit_mode=RAW_SUBMIT_MODE)

    def _create_connection(self, interpreter: str, launch_args: list[str]) -> SshProcessConnection:
        process = self._session.start_process(
            [interpreter, "-i", *launch_args], cwd=self._launch_cwd
        )
        return SshProcessConnection(process)

    def _fetch_welcome_text(self) -> str:
        startup = self._connection.read_until(NORMAL_PROMPT, timeout=WAIT_OR_CRASH_TIMEOUT)
        self._last_prompt = NORMAL_PROMPT
        return self._tweak_welcome_text(self._decode(startup.removesuffix(NORMAL_PROMPT)))

    def _restart_interpreter(self) -> None:
        self.close()
        self._connection = self._create_connection(self._interpreter, [])
        try:
            self._welcome_text = self._fetch_welcome_text()
        except BaseException:
            try:
                self.close()
            except Exception:
                logger.exception("Could not close the MicroPython process after restart failed")
            raise
        self._is_prepared = False
        self._cwd = None
        self._sys_path = None
        self._sys_implementation = None

    def close(self) -> None:
        self._connection.close()

    def get_device_id(self) -> str:
        return self._board_id or ""

    def get_minny_folder_path(self) -> str:
        return posixpath.join(self._session.info.home, ".minny")

    def get_dir_sep(self) -> str:
        return "/"

    def is_symlink(self, path: str) -> bool:
        try:
            return (
                self._session.files.stat(self._absolute_path(path), follow_symlinks=False).kind
                == "symlink"
            )
        except (FileNotFoundError, NotADirectoryError):
            return False

    def get_directory_info(self, path: str) -> DirectoryInfo:
        try:
            entries = self._session.files.listdir(self._absolute_path(path))
        except (FileNotFoundError, NotADirectoryError):
            return {}
        return {
            entry.name: (
                "dir"
                if entry.info.kind == "directory"
                else "file"
                if entry.info.kind == "file"
                else "other"
            )
            for entry in entries
        }

    def _raw_delete_recursively(self, paths: list[str]) -> None:
        for path in sorted(paths, key=len, reverse=True):
            self._session.files.remove(self._absolute_path(path), recursive=True)

    def _absolute_path(self, path: str) -> str:
        return path if posixpath.isabs(path) else posixpath.join(self.get_cwd(), path)
