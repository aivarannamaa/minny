#!/bin/sh
exec "${MINNY_ASKPASS_PYTHON:?}" -I "${0%/*}/_askpass.py" "$@"
