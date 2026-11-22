"""API 级测试：完整走 FastAPI 路由 + 两条真实回显线路（进程内）。"""
from __future__ import annotations

import asyncio
import socket
from contextlib import asynccontextmanager

import httpx
import pytest

from app.config import LineEndpoint
from app.main import create_app
from tests.echoutils import full_echo

MEASURE_BODY = {"lower": 512, "upper": 9000, "timeout_ms": 200, "attempts": 3}


@asynccontextmanager
async def stack(a_delay_ms=10, b_delay_ms=10):
    """两条回显线路 + 被测应用，全部跑在同一事件循环里。"""
    async with full_echo("a", max_size=1500, delay_ms=a_delay_ms) as ea, full_echo(
        "b", max_size=4000, delay_ms=b_delay_ms
    ) as eb:
        lines = {
            "a": LineEndpoint("a", "127.0.0.1", ea.udp_port, ea.ctrl_url),
            "b": LineEndpoint("b", "127.0.0.1", eb.udp_port, eb.ctrl_url),
        }
        app = create_app(lines)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client, ea, eb


async def wait_done(client, measurement_id, timeout_s=20.0):
    for _ in range(int(timeout_s / 0.05)):
        resp = await client.get(f"/api/measurements/{measurement_id}")
        assert resp.status_code == 200
        body = resp.json()
        if body["status"] != "running":
            return body
        await asyncio.sleep(0.05)
    raise TimeoutError(f"测量 {measurement_id} 超时未结束")


async def test_measure_publishes_recommendation():
    """超长丢包场景：测出线路 a 的阈值 1500 并发布建议。"""
    async with stack() as (client, ea, _):
        resp = await client.post("/api/measure", json=MEASURE_BODY)
        assert resp.status_code == 202
        rec = await wait_done(client, resp.json()["id"])
        assert rec["status"] == "completed"
        assert rec["max_payload"] == 1500
        assert rec["published"] is True
        assert rec["probes_sent"] < 200  # 对数级，不随 8488 的范围宽度线性增长

        snap = (await client.get("/api/recommendation")).json()
        assert snap["recommendation"]["max_payload"] == 1500
        assert snap["recommendation"]["line"] == "a"
        assert ea.stats.dropped_oversize >= 3


async def test_switch_clears_recommendation_immediately():
    """切线立即撤下旧建议；换线后测出线路 b 的阈值 4000。"""
    async with stack() as (client, _, __):
        rec = await wait_done(
            client, (await client.post("/api/measure", json=MEASURE_BODY)).json()["id"]
        )
        assert rec["status"] == "completed"

        resp = await client.post("/api/line/switch", json={"line": "b"})
        assert resp.status_code == 200
        assert resp.json()["changed"] is True
        assert resp.json()["recommendation"] is None  # 立即撤下
        snap = (await client.get("/api/recommendation")).json()
        assert snap["recommendation"] is None
        assert snap["active_line"] == "b"

        rec = await wait_done(
            client, (await client.post("/api/measure", json=MEASURE_BODY)).json()["id"]
        )
        assert rec["max_payload"] == 4000
        assert (await client.get("/api/recommendation")).json()["recommendation"][
            "max_payload"
        ] == 4000


async def test_undetermined_when_line_down_keeps_old_recommendation():
    """断线：最短包也超时 → undetermined，本轮不发布建议（旧建议保留）。"""
    async with stack() as (client, _, __):
        rec = await wait_done(
            client, (await client.post("/api/measure", json=MEASURE_BODY)).json()["id"]
        )
        assert rec["status"] == "completed"  # 线路 a 上已有 1500 的建议

        resp = await client.post("/api/lines/a/config", json={"down": True})
        assert resp.status_code == 200
        assert resp.json()["down"] is True

        rec = await wait_done(
            client, (await client.post("/api/measure", json=MEASURE_BODY)).json()["id"]
        )
        assert rec["status"] == "undetermined"
        assert rec["published"] is False
        assert "无法判定" in rec["detail"]
        # 本轮不发布建议：旧建议原样保留
        assert (await client.get("/api/recommendation")).json()["recommendation"][
            "max_payload"
        ] == 1500


async def test_switch_during_measurement_invalidates_result():
    """测量中切线（含切回原线路）：旧测量作废，建议被撤下。"""
    async with stack(a_delay_ms=60) as (client, _, __):
        body = {**MEASURE_BODY, "upper": 65507, "timeout_ms": 300}
        mid = (await client.post("/api/measure", json=body)).json()["id"]
        await asyncio.sleep(0.3)  # 让测量跑起来

        # a → b → a：即使切回原线路，epoch 已变，旧测量必须作废
        await client.post("/api/line/switch", json={"line": "b"})
        assert (await client.get("/api/recommendation")).json()["recommendation"] is None
        await client.post("/api/line/switch", json={"line": "a"})

        rec = await wait_done(client, mid)
        assert rec["status"] in ("aborted", "discarded")
        assert rec["published"] is False
        assert (await client.get("/api/recommendation")).json()["recommendation"] is None

        # 切换后重新开始测量才有效
        rec = await wait_done(
            client, (await client.post("/api/measure", json=MEASURE_BODY)).json()["id"]
        )
        assert rec["status"] == "completed"
        assert rec["max_payload"] == 1500
        assert (await client.get("/api/recommendation")).json()["recommendation"][
            "max_payload"
        ] == 1500


async def test_concurrent_measurement_rejected():
    """单并发：测量进行中再发起返回 409。"""
    async with stack(a_delay_ms=60) as (client, _, __):
        body = {**MEASURE_BODY, "upper": 65507}
        first = await client.post("/api/measure", json=body)
        assert first.status_code == 202
        second = await client.post("/api/measure", json=body)
        assert second.status_code == 409
        await wait_done(client, first.json()["id"])


async def test_line_config_proxy_and_listing():
    """通过主服务代理调整线路模拟参数，并能读到统计。"""
    async with stack() as (client, ea, _):
        resp = await client.post(
            "/api/lines/a/config", json={"max_size": 2000, "delay_ms": 5}
        )
        assert resp.status_code == 200
        assert resp.json()["max_size"] == 2000
        assert ea.cfg.max_size == 2000

        lines = (await client.get("/api/lines")).json()
        by_name = {l["name"]: l for l in lines}
        assert by_name["a"]["reachable"] is True
        assert by_name["a"]["config"]["max_size"] == 2000
        assert by_name["b"]["config"]["max_size"] == 4000

        resp = await client.post("/api/lines/nope/config", json={"down": True})
        assert resp.status_code == 404
        assert (await client.post("/api/lines/nope/stats/reset")).status_code == 404

        # 统计清零走主服务代理，可清掉累计计数。
        ea.stats.received = ea.stats.echoed = 5
        reset = await client.post("/api/lines/a/stats/reset")
        assert reset.status_code == 200
        assert reset.json()["received"] == 0 and reset.json()["echoed"] == 0


async def test_validation():
    """入参校验：lower>upper、越界长度、未知线路。"""
    async with stack() as (client, _, __):
        assert (
            await client.post("/api/measure", json={"lower": 100, "upper": 50})
        ).status_code == 422
        assert (
            await client.post(
                "/api/measure", json={"lower": 1, "upper": 70000}
            )
        ).status_code == 422
        assert (
            await client.post("/api/line/switch", json={"line": "z"})
        ).status_code == 404


async def test_quota_config_proxy_and_stats_fields():
    """在线调整总槽位与短包保留数；统计里有待发数与额度丢弃数。"""
    async with stack() as (client, ea, _):
        resp = await client.post(
            "/api/lines/a/config", json={"total_slots": 5, "short_reserved": 2}
        )
        assert resp.status_code == 200
        assert resp.json()["total_slots"] == 5
        assert resp.json()["short_reserved"] == 2
        assert ea.cfg.total_slots == 5 and ea.cfg.short_reserved == 2

        stats = (await client.get("/api/lines")).json()[0]["stats"]
        for key in ("pending", "long_pending", "short_pending",
                    "dropped_quota", "active_timers", "timer_bound"):
            assert key in stats, key
        assert stats["pending"] == 0
        assert stats["timer_bound"] == 1


async def test_quota_patch_rejected_when_backlog_exceeds_new_limit():
    """待发总数或长包数超过拟设额度时，整次修改被拒绝，配置保持原值。"""
    async with stack() as (client, ea, _):
        # 用长延迟堆积待发包：总槽位 10、短包保留 0 → 长包额度 10。
        assert (await client.post(
            "/api/lines/a/config", json={"delay_ms": 1500, "total_slots": 10,
                                         "short_reserved": 0}
        )).status_code == 200
        # 用独立套接字发包（不要用回显线路自己的 UDP 口，否则回包会再次入队）。
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sender.bind(("127.0.0.1", 0))
        try:
            for _ in range(6):
                sender.sendto(b"L" * 100, ("127.0.0.1", ea.udp_port))
            for _ in range(100):
                if ea.stats.pending >= 6:
                    break
                await asyncio.sleep(0.02)
            assert ea.stats.pending == 6 and ea.stats.long_pending == 6

            # 新总槽位 5 < 待发 6 → 拒绝，且两边配置都没变。
            resp = await client.post("/api/lines/a/config", json={"total_slots": 5})
            assert resp.status_code == 409
            assert "本次修改被整体拒绝" in resp.json()["detail"]
            assert ea.cfg.total_slots == 10

            # 总槽位不变(6)、保留 2 → 长包额度 4 < 当前长包 6 → 拒绝。
            resp = await client.post(
                "/api/lines/a/config", json={"total_slots": 6, "short_reserved": 2}
            )
            assert resp.status_code == 409
            assert "长包" in resp.json()["detail"]
            assert ea.cfg.short_reserved == 0 and ea.cfg.total_slots == 10

            # 只改保留数、不改槽位：拟设长包额度 10-4=6 >= 当前 6 → 允许。
            resp = await client.post("/api/lines/a/config", json={"short_reserved": 4})
            assert resp.status_code == 200
            assert resp.json()["short_reserved"] == 4
            # 短包保留数超过总槽位：拒绝。
            resp = await client.post(
                "/api/lines/a/config", json={"total_slots": 3, "short_reserved": 4}
            )
            assert resp.status_code == 409

            # 等延迟回包全部释放，避免影响同进程其他用例。
            for _ in range(150):
                if ea.stats.pending == 0:
                    break
                await asyncio.sleep(0.02)
            await client.post("/api/lines/a/config", json={"delay_ms": 10})
        finally:
            sender.close()


async def test_quota_drop_and_backlog_visible_in_line_stats():
    """线上真实发短包/长包：额度不足时丢弃新包，统计可见。"""
    async with stack() as (client, ea, _):
        assert (await client.post(
            "/api/lines/a/config",
            json={"delay_ms": 300, "total_slots": 3, "short_reserved": 1},
        )).status_code == 200
        # 长包额度 = 3-1 = 2，连发 4 个 → 收 2 丢 2。
        sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sender.bind(("127.0.0.1", 0))
        try:
            for _ in range(4):
                sender.sendto(b"L" * 100, ("127.0.0.1", ea.udp_port))
            # 短包可占剩下的 1 个总槽位 → 收 1 丢 1。
            for _ in range(2):
                sender.sendto(b"S" * 10, ("127.0.0.1", ea.udp_port))
            for _ in range(100):
                if ea.stats.pending == 3 and ea.stats.dropped_quota == 3:
                    break
                await asyncio.sleep(0.01)
            assert ea.stats.long_pending == 2
            assert ea.stats.short_pending == 1
            assert ea.stats.dropped_quota == 3

            stats = {l["name"]: l for l in (await client.get("/api/lines")).json()}[
                "a"
            ]["stats"]
            assert stats["pending"] == 3
            assert stats["dropped_quota"] == 3

            # 300ms 延迟到期后全部发出、槽位归零。
            for _ in range(150):
                if ea.stats.pending == 0:
                    break
                await asyncio.sleep(0.02)
            assert ea.stats.pending == 0
            assert ea.stats.echoed == 3
        finally:
            sender.close()
