"""MicroPython-side execution of the virtual device's startup files."""

import sys


def _run_file(path, namespace):
    try:
        with open(path) as source:
            code = source.read()
    except OSError as error:
        if error.args[0] == 2:  # ENOENT: startup files are optional.
            return True
        sys.print_exception(error)  # type: ignore[missing-attribute]
        return False
    try:
        namespace["__file__"] = path
        # Startup scripts intentionally execute in the REPL's shared global namespace.
        exec(compile(code, path, "exec"), namespace)  # noqa: S102
        return True
    except BaseException as error:
        sys.print_exception(error)  # type: ignore[missing-attribute]
        return False


def run(raw, namespace):
    if _run_file("boot.py", namespace) and not raw:
        _run_file("main.py", namespace)
