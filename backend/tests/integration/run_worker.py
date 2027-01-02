"""Starts a real background program, but with a queue of our own instead of the one that
`make up` uses: python -m tests.integration.run_worker app.workers.reconciler <queue>"""

import runpy
import sys

from app.messaging import broker

if __name__ == "__main__":
    _, program, queue = sys.argv
    # Before the program is loaded, so that it sees only this name.
    broker.RECONCILIATION_QUEUE = queue
    runpy.run_module(program, run_name="__main__")
