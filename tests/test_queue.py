"""回显线路待发队列测试：槽位额度、长短包预留、EDF 顺序、固定定时器数。

直接驱动 :class:`echo.server.EchoQueue`，用假 send 回调记录实际发送顺序，
不依赖真实 UDP，便于精确控制发送时刻与发送失败。
"""
from __future__ import annotations

import asyncio

from echo.server import (
    MAX_ACTIVE_TIMERS,
    SHORT_PAYLOAD_MAX,
    EchoQueue,
    LineConfig,
    LineStats,
)


def make_queue(total_slots=8, short_reserved=2, delay_factory=None):
    """构造队列；send_at 由 delay_factory(序号) 决定，便于构造乱序到期。"""
    cfg = LineConfig(total_slots=total_slots, short_reserved=short_reserved)
    stats = LineStats()
    sent: list[bytes] = []
    fail_on: set[bytes] = set()

    def send(data: bytes, addr) -> None:  # noqa: ANN001
        if data in fail_on:
            raise OSError("模拟发送失败")
        sent.append(data)

    q = EchoQueue(cfg, stats, send)
    return q, stats, sent, fail_on


def payload(size: int, tag: int) -> bytes:
    return bytes([tag % 256]) * size


async def test_long_packets_fill_only_non_reserved_slots():
    """长包最多占 total_slots - short_reserved；其余额度不足即丢弃并计数。"""
    q, stats, sent, _ = make_queue(total_slots=8, short_reserved=2)
    loop = asyncio.get_running_loop()
    now = loop.time()
    try:
        accepted = [q.enqueue(payload(100, i), ("x", i), now + 0.05) for i in range(10)]
        assert accepted == [True] * 6 + [False] * 4
        assert stats.long_pending == 6
        assert stats.pending == 6
        assert stats.dropped_quota == 4

        # 短包仍可占剩余 2 个普通槽位（总数封顶 8）。
        assert q.enqueue(payload(SHORT_PAYLOAD_MAX, 90), ("x", 90), now + 0.05)
        assert q.enqueue(payload(1, 91), ("x", 91), now + 0.05)
        assert not q.enqueue(payload(1, 92), ("x", 92), now + 0.05)
        assert stats.pending == 8
        assert stats.dropped_quota == 5
        await asyncio.sleep(0.1)
        assert len(sent) == 8 and stats.pending == 0
    finally:
        q.close()


async def test_short_packets_may_use_any_empty_slot():
    """短包不受长包额度限制，可填满全部槽位（包括保留位）。"""
    q, stats, sent, _ = make_queue(total_slots=5, short_reserved=4)
    loop = asyncio.get_running_loop()
    now = loop.time()
    try:
        assert [q.enqueue(payload(64, i), ("x", i), now + 0.05) for i in range(5)] == [
            True
        ] * 5
        assert stats.short_pending == 5
        assert stats.long_pending == 0
        assert not q.enqueue(payload(65, 9), ("x", 9), now + 0.05)  # 长包 0 额度
        assert stats.dropped_quota == 1
        await asyncio.sleep(0.1)
        assert len(sent) == 5
    finally:
        q.close()


async def test_drop_order_checks_down_oversize_before_quota():
    """原有丢包判定先于额度：断线/超长计数不计入额度丢弃。"""
    from tests.echoutils import raw_echo

    async with raw_echo(max_size=100, total_slots=1, short_reserved=0) as echo:
        loop = asyncio.get_running_loop()
        transport = echo.protocol.transport
        # 超长包被原有规则拦下，不占槽位。
        transport.sendto(b"x" * 200, ("127.0.0.1", echo.port))
        await asyncio.sleep(0.02)
        assert echo.stats.dropped_oversize == 1
        assert echo.stats.long_pending == 0
        echo.cfg.down = True
        transport.sendto(b"x" * 10, ("127.0.0.1", echo.port))
        await asyncio.sleep(0.02)
        assert echo.stats.dropped_down == 1
        assert echo.stats.dropped_quota == 0


async def test_edf_order_uses_enqueue_time_send_at():
    """已入队包沿用入队时定下的发送时刻：先到期的先发，与入队顺序无关。"""
    q, stats, sent, _ = make_queue(total_slots=8, short_reserved=0)
    loop = asyncio.get_running_loop()
    now = loop.time()
    try:
        # 故意乱序入队：先入队的到期晚，后入队的到期早。
        q.enqueue(b"late", ("x", 1), now + 0.15)
        q.enqueue(b"early", ("x", 2), now + 0.03)
        q.enqueue(b"mid", ("x", 3), now + 0.09)
        await asyncio.sleep(0.25)
        assert [d.decode() for d in sent] == ["early", "mid", "late"]
        assert stats.echoed == 3
    finally:
        q.close()


async def test_delay_change_does_not_affect_queued_packets():
    """入队后再改延迟，只影响新包；已入队包的发送时刻不变。"""
    q, stats, sent, _ = make_queue(total_slots=8, short_reserved=0)
    loop = asyncio.get_running_loop()
    now = loop.time()
    try:
        q.enqueue(b"old", ("x", 1), now + 0.05)
        # 模拟线路配置在延迟期间被改大：新包的 send_at 由调用方按新配置计算。
        q.cfg.delay_ms = 500
        q.enqueue(b"new", ("x", 2), loop.time() + 0.5)
        await asyncio.sleep(0.1)
        assert sent == [b"old"]  # 旧包按原 50ms 到期发出
        assert stats.pending == 1
    finally:
        q.close()


async def test_send_failure_releases_slot():
    """发送调用失败也腾出槽位，并计入 send_failed。"""
    q, stats, sent, fail_on = make_queue(total_slots=1, short_reserved=0)
    loop = asyncio.get_running_loop()
    fail_on.add(b"bad")
    try:
        assert q.enqueue(b"bad", ("x", 1), loop.time() + 0.02)
        assert not q.enqueue(b"wait", ("x", 2), loop.time() + 0.02)  # 槽位已满
        await asyncio.sleep(0.06)
        assert stats.send_failed == 1
        assert stats.pending == 0
        assert q.enqueue(b"ok", ("x", 3), loop.time() + 0.02)  # 槽位已释放
        await asyncio.sleep(0.06)
        assert sent == [b"ok"]
    finally:
        q.close()


async def test_active_timers_bounded_independent_of_capacity():
    """活跃回包定时器数恒为 <= MAX_ACTIVE_TIMERS，与队列容量无关。"""
    q, stats, sent, _ = make_queue(total_slots=10_000, short_reserved=0)
    loop = asyncio.get_running_loop()
    try:
        now = loop.time()
        for i in range(2000):
            # 每个包到期时刻都不同，仍只应有一个调度定时器。
            q.enqueue(payload(10, i), ("x", i), now + 0.02 + i * 0.0005)
            assert stats.active_timers <= MAX_ACTIVE_TIMERS
        assert stats.pending == 2000
        await asyncio.sleep(1.2)
        assert len(sent) == 2000
        assert stats.active_timers == 0
    finally:
        q.close()


async def test_many_distinct_deadlines_keep_one_timer():
    """大量不同到期时刻的包在队时，活跃定时器数仍不超过上限。"""
    q, stats, sent, _ = make_queue(total_slots=10_000, short_reserved=0)
    loop = asyncio.get_running_loop()
    try:
        now = loop.time()
        for i in range(2000):
            q.enqueue(payload(10, i), ("x", i), now + 0.02 + i * 0.0005)
            assert stats.active_timers <= MAX_ACTIVE_TIMERS
        assert stats.pending == 2000
        await asyncio.sleep(1.2)
        assert len(sent) == 2000
        assert stats.active_timers == 0
    finally:
        q.close()
