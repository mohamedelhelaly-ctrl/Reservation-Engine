"""Background loop that applies stored webhook events.

This file has NO business rules. It only decides when to call the service function
payments.process_pending_events, which does all the work (and is also what the tests exercise).
Same shape as the sweeper: a thread, a stop flag, and a loop that survives any error.
"""
import logging
import threading

from app.services import payments
from app.services.payments import InboxPass

logger = logging.getLogger(__name__)


class InboxWorker:
    def __init__(self, interval_seconds: float, batch_size: int) -> None:
        self.interval_seconds = interval_seconds
        self.batch_size = batch_size
        self._stop = threading.Event()  # set = "please stop"; also wakes the sleep below
        self._thread: threading.Thread | None = None

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def run_once(self) -> InboxPass:
        """One pass over the oldest pending events (at most batch_size)."""
        return payments.process_pending_events(self.batch_size)

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("inbox worker already started")
        # daemon=True: if the process dies, the thread must not keep it alive. Nothing is
        # lost either way: each event is applied in its own atomic transaction, and a killed
        # one is simply still pending (the startup drain picks it up).
        self._thread = threading.Thread(target=self._loop, name="inbox-worker", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 10.0) -> None:
        """Ask the loop to stop and wait for it. An in-flight pass finishes its current event."""
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)
            if self._thread.is_alive():
                logger.warning("inbox worker thread did not stop within %.0f s", timeout)

    def _loop(self) -> None:
        logger.info("inbox worker started (every %.1f s, batch %d)", self.interval_seconds, self.batch_size)
        while not self._stop.is_set():
            handled = 0
            try:
                result = self.run_once()
                # Skipped events (locked by someone else) do not count: if everything was
                # skipped, going again at once would only spin. Failed events do count:
                # each one used up an attempt, and attempts are capped, so this ends.
                handled = result.processed + result.failed
                if handled:
                    logger.info(
                        "inbox worker: %d processed, %d failed, %d skipped",
                        result.processed, result.failed, result.skipped,
                    )
            except Exception:  # noqa: BLE001 - the loop must survive anything; it is logged, not hidden
                logger.exception("inbox worker pass failed; will try again")
            if handled >= self.batch_size:
                continue  # a full batch means there is probably more waiting: go again now
            # Sleep, but wake immediately if stop() is called.
            self._stop.wait(self.interval_seconds)
        logger.info("inbox worker stopped")
