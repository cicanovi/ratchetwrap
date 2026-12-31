"""Host name of the guest kit: the same objects as ``ratchetworks_sdk.infra.guest``, never a second copy.

A worker has no SDK. There the bytes of ``infra/guest.py`` are staged under this name.
"""
from ratchetworks_sdk.infra.guest import (Row, Files, Send, Edits, endpoint, exchange, forward, program, progress, relay, requiring, start,
                                          stdin_command, structured, unique, validate)

__all__ = ["Row","Files","Send","Edits", "endpoint", "exchange", "forward", "program", "progress", "relay", "requiring", "start", "stdin_command",
           "structured", "unique", "validate"]

if __name__ == "__main__":
    from sys import argv
    start(argv[1:])
