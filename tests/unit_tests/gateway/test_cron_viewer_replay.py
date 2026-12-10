# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.

from types import SimpleNamespace

import pytest

from agent_gateway.cron import live_bus


@pytest.fixture
def local_bus(monkeypatch):
    clock = SimpleNamespace(now=100)
    monkeypatch.setattr(live_bus, "time", SimpleNamespace(monotonic=lambda: clock.now))
    monkeypatch.setattr(live_bus, "_redis_client", lambda: None)
    return live_bus.CronLiveBus(queue_size=2, replay_ttl_seconds=10), clock


def publish(bus, sid, sequence):
    bus.publish(sid, {"event": "chat.delta", "payload": {"live_seq": sequence, "content": "token"}})


def drain(queue):
    return [queue.get_nowait()["payload"]["live_seq"] for _ in range(queue.qsize())]


def test_slow_viewer_drops_oldest_without_losing_frames_for_fast_viewer(local_bus):
    bus, _ = local_bus
    fast = bus.subscribe("session")
    slow = bus.subscribe("session")
    other = bus.subscribe("unrelated")
    observed = []
    for seq in range(4):
        publish(bus, "session", seq)
        observed.extend(drain(fast))
    assert observed == [0, 1, 2, 3]
    assert drain(slow) == [2, 3]
    assert other.empty()


def test_replay_lifetime_starts_when_last_viewer_leaves(local_bus):
    bus, clock = local_bus
    first = bus.subscribe("session")
    second = bus.subscribe("session")
    publish(bus, "session", 1)
    bus.unsubscribe("session", first)
    clock.now += 20
    third = bus.subscribe("session")
    assert drain(third) == [1]
    bus.unsubscribe("session", second)
    bus.unsubscribe("session", third)

    clock.now += 9
    reconnect = bus.subscribe("session")
    assert drain(reconnect) == [1]
    bus.unsubscribe("session", reconnect)
    clock.now += 10
    after_expiry = bus.subscribe("session")
    assert drain(after_expiry) == []
    publish(bus, "session", 1)
    assert drain(after_expiry) == [1]


def test_new_unwatched_frame_extends_only_its_session_replay(local_bus):
    bus, clock = local_bus
    publish(bus, "active", 1)
    publish(bus, "quiet", 2)
    clock.now += 9
    publish(bus, "active", 3)
    clock.now += 1
    assert drain(bus.subscribe("quiet")) == []
    assert drain(bus.subscribe("active")) == [1, 3]
