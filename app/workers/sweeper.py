"""Background loop that tidies up expired holds.

This file has NO business rules. It only decides when to call the service function
holds.expire_stale_holds, which does all the work (and is also what the tests exercise).
"""
import logging
import threading

from app.services import holds

logger = logging.getLogger(__name__)


class Sweeper:
    def __init__(self, interval_seconds: float, batch_size: int) -> None:
        self.interval_seconds = interval_seconds
        self.batch_size = batch_size
        self._stop = threading.Event()  # set = "please stop"; also wakes the sleep below
        self._thread: threading.Thread | None = None

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def run_once(self) -> int:
        """One pass. Returns how many holds were released."""
        return holds.expire_stale_holds(self.batch_size)

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("sweeper already started")
        # daemon=True: if the process dies, the thread must not keep it alive. Nothing is
        # lost either way: each unit is released in its own atomic transaction.
        self._thread = threading.Thread(target=self._loop, name="sweeper", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        """Ask the loop to stop and wait for it. An in-flight pass finishes its current unit."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)
            if self._thread.is_alive():
                logger.warning("sweeper thread did not stop within %.0f s", timeout)

    def _loop(self) -> None:
        logger.info("sweeper started (every %.1f s, batch %d)", self.interval_seconds, self.batch_size)
        while not self._stop.is_set():
            released = 0
            try:
                released = self.run_once()
                if released:
                    logger.info("sweeper released %d expired hold(s)", released)
            except Exception:  # noqa: BLE001 - the loop must survive anything; it is logged, not hidden
                logger.exception("sweeper pass failed; will try again")
            if released >= self.batch_size:
                continue  # a full batch means there is probably more waiting: go again now
            # Sleep, but wake immediately if stop() is called.
            self._stop.wait(self.interval_seconds)
        logger.info("sweeper stopped")
