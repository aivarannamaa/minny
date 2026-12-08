import threading
from logging import Logger, getLogger

from minny.connection import MicroPythonConnection
from minny.ssh import RemoteProcess
from minny.target import INTERRUPT_CMD, WAIT_OR_CRASH_TIMEOUT

logger: Logger = getLogger(__name__)


class SshProcessConnection(MicroPythonConnection):
    """Adapt an SSH session's child process to the MicroPython REPL byte stream."""

    def __init__(self, process: RemoteProcess) -> None:
        super().__init__()
        self._process = process
        self._readers = (
            threading.Thread(target=self._read_stdout, daemon=True),
            threading.Thread(target=self._read_stderr, daemon=True),
        )
        for reader in self._readers:
            reader.start()

    def write(self, data: bytes) -> int:
        if data == INTERRUPT_CMD:
            self._process.interrupt(timeout=WAIT_OR_CRASH_TIMEOUT)
            return len(data)

        written = self._process.stdin.write(data)
        self._process.stdin.flush()
        return written

    def _read_stdout(self) -> None:
        try:
            while data := self._process.stdout.read1(65536):
                if not self._reader_stopped:
                    self._make_output_available(data)
            self._error = f"Remote MicroPython exited with status {self._process.wait()}"
        except Exception as exc:
            self._error = str(exc)

    def _read_stderr(self) -> None:
        # Drain native stderr independently so it cannot interrupt REPL framing.
        try:
            while data := self._process.stderr.read1(65536):
                logger.warning(
                    "Remote MicroPython stderr: %s", data.decode(errors="replace").rstrip()
                )
        except Exception as exc:
            logger.debug("Remote MicroPython stderr reader stopped: %s", exc)

    def close(self) -> None:
        self.stop_reader()
        self._process.kill(timeout=WAIT_OR_CRASH_TIMEOUT)
        self._process.wait(timeout=WAIT_OR_CRASH_TIMEOUT)
        for reader in self._readers:
            reader.join()
        self._process.stdin.close()
        self._process.stdout.close()
        self._process.stderr.close()
