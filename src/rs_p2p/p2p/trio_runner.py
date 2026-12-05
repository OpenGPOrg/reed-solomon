"""Thread-safe background Trio event loop runner bridging sync callers to py-libp2p."""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager
import queue
import threading
from typing import Any, Awaitable, Callable, Optional, TypeVar

import trio

T = TypeVar("T")
R = TypeVar("R")


class TrioLoopRunner:
    """Owns a dedicated daemon thread executing trio.run() for py-libp2p services."""

    def __init__(self, name: str = "libp2p-trio") -> None:
        self._name = name
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._token: Optional[trio.lowlevel.TrioToken] = None
        self._stop_event: Optional[trio.Event] = None
        self._running = False

    @property
    def is_running(self) -> bool:
        with self._lock:
            return (
                self._running
                and self._token is not None
                and self._thread is not None
                and self._thread.is_alive()
            )

    def start(
        self,
        lifecycle_cm_factory: Callable[[trio.Nursery], AbstractAsyncContextManager[T]],
        startup_timeout: float = 20.0,
    ) -> T:
        """Start background Trio loop, enter lifecycle context manager, and return state."""
        with self._lock:
            if self._running:
                raise RuntimeError(f"TrioLoopRunner '{self._name}' is already running")

            ready_q: queue.Queue[tuple[str, Any]] = queue.Queue(maxsize=1)

            def _thread_entry() -> None:
                async def _main() -> None:
                    self._token = trio.lowlevel.current_trio_token()
                    self._stop_event = trio.Event()
                    try:
                        async with trio.open_nursery() as nursery:
                            async with lifecycle_cm_factory(nursery) as state:
                                ready_q.put(("ok", state))
                                await self._stop_event.wait()
                            # Cancel background tasks (e.g. relay refresh workers) once stack exits
                            nursery.cancel_scope.cancel()
                    except BaseException as exc:
                        if ready_q.empty():
                            ready_q.put(("err", exc))
                        else:
                            raise

                try:
                    trio.run(_main)
                except BaseException as exc:
                    if ready_q.empty():
                        ready_q.put(("err", exc))

            thread = threading.Thread(target=_thread_entry, name=self._name, daemon=True)
            self._thread = thread
            self._running = True
            thread.start()

        try:
            kind, payload = ready_q.get(timeout=startup_timeout)
        except queue.Empty as exc:
            self.stop(timeout=2.0)
            raise TimeoutError(
                f"Timed out after {startup_timeout}s waiting for '{self._name}' startup"
            ) from exc

        if kind == "err":
            self.stop(timeout=2.0)
            raise payload
        return payload

    def run(
        self,
        coro_fn: Callable[..., Awaitable[R]],
        *args: Any,
        timeout: Optional[float] = None,
    ) -> R:
        """Execute an async Trio function synchronously from any external thread."""
        with self._lock:
            token = self._token
            thread = self._thread
            running = self._running

        if not running or token is None or thread is None or not thread.is_alive():
            raise RuntimeError(f"TrioLoopRunner '{self._name}' is not running")

        if timeout is None:
            return trio.from_thread.run(coro_fn, *args, trio_token=token)

        async def _bounded() -> R:
            try:
                with trio.fail_after(float(timeout)):
                    return await coro_fn(*args)
            except trio.TooSlowError as exc:
                raise TimeoutError(f"Trio call timed out after {timeout}s") from exc

        return trio.from_thread.run(_bounded, trio_token=token)

    def stop(self, timeout: float = 5.0) -> None:
        """Signal shutdown and wait for the background Trio thread to exit."""
        with self._lock:
            token = self._token
            stop_event = self._stop_event
            thread = self._thread
            self._running = False

        if token is not None and stop_event is not None:
            try:
                trio.from_thread.run_sync(stop_event.set, trio_token=token)
            except (trio.RunFinishedError, RuntimeError):
                pass

        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

        with self._lock:
            self._token = None
            self._stop_event = None
            self._thread = None
