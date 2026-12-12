"""In-flight unary/batch cancellation registry.

The core sends a cancel frame for a request uid whose waiter is gone (client
disconnect, deadline, dispatch timeout). The worker never interrupts a running
call; it marks the uid here and the pipeline observes the flag at the next
stage boundary.

Late frames are common (the core may cancel just as the worker finishes), so
cancelling an unknown uid is a no-op. Entries are removed by the dispatch path
when the request completes.
"""

import threading


class CancellationRegistry:
    """Thread-safe uid → cancellation event map.

    One process-wide instance (:data:`CANCEL_REGISTRY`) is shared by the
    asyncio loop and the continuous-batching I/O thread.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[str, threading.Event] = {}

    def register(self, uid: str) -> threading.Event:
        """Create the cancellation event for *uid* (replacing a stale one)."""
        event = threading.Event()
        with self._lock:
            self._events[uid] = event
        return event

    def cancel(self, uid: str) -> bool:
        """Mark *uid* cancelled. Returns False when it is not in flight."""
        with self._lock:
            event = self._events.get(uid)
        if event is None:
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


CANCEL_REGISTRY = CancellationRegistry()
