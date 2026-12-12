"""In-flight unary/batch cancellation registry.

The core sends a cancel frame for a request uid whose waiter is gone (client
disconnect, deadline, dispatch timeout). The worker never interrupts a running
call; it marks the uid here and the pipeline observes the flag at the next
stage boundary.

Late frames are common (the core may cancel just as the worker finishes), so
cancelling an unknown uid is a no-op. Entries are removed by the dispatch path
when the request completes.

The receive loop dispatches cancel frames and request tasks independently, so a
cancel can run before its request task reaches ``register``. A cancel for an
unregistered uid is therefore remembered as a bounded tombstone: the matching
``register`` returns an already-set event instead of losing the cancel.
"""

import threading
import time

# How long a cancel for an unregistered uid is remembered, and how many such
# uids are retained. The window only needs to cover the task-scheduling gap
# between dispatching a request and its task registering; bounding both age and
# count keeps late cancels for finished requests from growing the map.
CANCEL_TOMBSTONE_TTL_S = 60.0
CANCEL_TOMBSTONE_CAPACITY = 1024


class CancellationRegistry:
    """Thread-safe uid → cancellation event map.

    One process-wide instance (:data:`CANCEL_REGISTRY`) is shared by the
    asyncio loop and the continuous-batching I/O thread.
    """

    def __init__(self, clock=time.monotonic) -> None:
        self._lock = threading.Lock()
        self._events: dict[str, threading.Event] = {}
        self._tombstones: dict[str, float] = {}
        self._clock = clock

    def register(self, uid: str) -> threading.Event:
        """Create the cancellation event for *uid* (replacing a stale one).

        A cancel that beat this registration left a tombstone; the returned
        event is already set so the pipeline exits at its next stage boundary.
        """
        event = threading.Event()
        with self._lock:
            recorded = self._tombstones.pop(uid, None)
            if (
                recorded is not None
                and self._clock() - recorded < CANCEL_TOMBSTONE_TTL_S
            ):
                event.set()
            self._events[uid] = event
        return event

    def cancel(self, uid: str) -> bool:
        """Mark *uid* cancelled. Returns False when it is not in flight yet.

        An unregistered uid still gets a tombstone so its registration starts
        cancelled. Cancels for requests that already finished only leave that
        bounded tombstone and affect nothing.
        """
        with self._lock:
            event = self._events.get(uid)
            if event is None:
                self._record_tombstone(uid)
                return False
            event.set()
            return True

    def unregister(self, uid: str) -> None:
        """Drop *uid*'s entry; later cancel frames are no-ops."""
        with self._lock:
            self._events.pop(uid, None)

    def is_cancelled(self, uid: str) -> bool:
        """Whether *uid* is in flight and has been cancelled."""
        with self._lock:
            event = self._events.get(uid)
        return event is not None and event.is_set()

    def tombstone_count(self) -> int:
        """Number of cancels remembered for uids that have not registered."""
        with self._lock:
            return len(self._tombstones)

    def _record_tombstone(self, uid: str) -> None:
        """Remember a cancel for *uid*; caller holds the lock."""
        now = self._clock()
        stale = [
            key
            for key, recorded in self._tombstones.items()
            if now - recorded >= CANCEL_TOMBSTONE_TTL_S
        ]
        for key in stale:
            del self._tombstones[key]
        if len(self._tombstones) >= CANCEL_TOMBSTONE_CAPACITY:
            oldest = min(self._tombstones, key=lambda key: self._tombstones[key])
            del self._tombstones[oldest]
        self._tombstones[uid] = now


CANCEL_REGISTRY = CancellationRegistry()
