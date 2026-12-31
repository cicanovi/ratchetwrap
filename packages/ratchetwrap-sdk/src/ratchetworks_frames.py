"""Host name of the frame module: the same objects as ``ratchetworks_sdk.infra.frames``, never a second copy.

A worker has no SDK. There the bytes of ``infra/frames.py`` are staged under this name.
"""
from ratchetworks_sdk.infra.frames import Collector, FrameSet, program, relay, start

__all__ = ["Collector", "FrameSet", "program", "relay", "start"]

if __name__ == "__main__":
    from sys import argv
    start(argv[1:])
