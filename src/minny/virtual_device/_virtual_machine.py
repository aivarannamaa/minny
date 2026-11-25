"""MicroPython-side machine extension, loaded by this package's device bootstrap."""

from machine import *  # type: ignore[import-not-found]

_device_id = b""  # Will be filled in during set-up


def unique_id() -> bytes:
    return _device_id
