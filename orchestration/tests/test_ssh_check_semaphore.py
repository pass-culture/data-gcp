import asyncio
import threading
import time

from common.hooks import gce


def test_ssh_checks_are_capped_across_callers(monkeypatch):
    """At most TRIGGERER_MAX_CONCURRENT_SSH blocking SSH calls run at once, whatever the
    number of monitors checking at the same time (as on a triggerer restart)."""
    monkeypatch.setenv("TRIGGERER_MAX_CONCURRENT_SSH", "2")
    in_flight, peak, lock = 0, 0, threading.Lock()

    def fake_ssh_command():
        nonlocal in_flight, peak
        with lock:
            in_flight += 1
            peak = max(peak, in_flight)
        time.sleep(0.05)
        with lock:
            in_flight -= 1
        return "STATUS:running"

    async def one_check():
        loop = asyncio.get_running_loop()
        async with gce.ssh_check_semaphore():
            return await loop.run_in_executor(None, fake_ssh_command)

    async def many_checks():
        return await asyncio.gather(*(one_check() for _ in range(6)))

    results = asyncio.run(many_checks())
    assert results == ["STATUS:running"] * 6
    assert peak == 2


def test_one_semaphore_per_event_loop():
    async def get():
        return gce.ssh_check_semaphore()

    async def same_loop_twice():
        return await get(), await get()

    first, second = asyncio.run(same_loop_twice())
    assert first is second
    # a new event loop gets its own semaphore (an asyncio.Semaphore is bound to one loop)
    assert asyncio.run(get()) is not first
