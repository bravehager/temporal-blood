"""Counts the random cases that really ran, over all processes: Hypothesis may
run fewer than it was asked for."""

import os
from contextlib import contextmanager

FILE = os.open(os.environ.get("TALLY", os.devnull), os.O_WRONLY | os.O_APPEND | os.O_CREAT)


@contextmanager
def counted():
    """One case: adds a dot to the file TALLY if it passes, else an F."""
    try:
        yield
    except AssertionError:
        os.write(FILE, b"F")
        raise
    os.write(FILE, b".")
