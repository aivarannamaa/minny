import select
import threading

from .common import UserError
from .connection import MicroPythonConnection


class SubprocessConnection(MicroPythonConnection):
    def __init__(
        self, executable: str, args: list[str], *, cwd: str, preserve_output_newlines: bool = False
    ) -> None:
        try:
            import termios

            import ptyprocess
        except ImportError as exc:
            raise UserError(
                "Local MicroPython requires a Unix PTY and the 'ptyprocess' package"
            ) from exc

        super().__init__()

        def disable_output_newline_translation() -> None:
            # Child stdout is the PTY slave. Preserve the interpreter's CRLF echo.
            settings = termios.tcgetattr(1)
            settings[1] &= ~termios.ONLCR
            termios.tcsetattr(1, termios.TCSANOW, settings)

        self._proc: ptyprocess.PtyProcess | None = ptyprocess.PtyProcess.spawn(
            [executable, *args],
            cwd=cwd,
            echo=False,
            preexec_fn=disable_output_newline_translation if preserve_output_newlines else None,
        )
        self._reading_thread = threading.Thread(target=self._listen_output, daemon=True)
        self._reading_thread.start()

    def write(self, data: bytes) -> int:
        assert self._proc is not None
        return self._proc.write(data)

    def _listen_output(self) -> None:
        proc = self._proc
        assert proc is not None
        try:
            while not self._reader_stopped:
                readable, _, _ = select.select([proc.fd], [], [], 0.1)
                if readable:
                    self._make_output_available(proc.read())
        except EOFError:
            self._error = "EOF"
        except OSError as exc:
            self._error = str(exc)

    def close(self) -> None:
        if self._proc is not None:
            self.stop_reader()
            self._reading_thread.join()
            self._proc.close()
            self._proc = None
