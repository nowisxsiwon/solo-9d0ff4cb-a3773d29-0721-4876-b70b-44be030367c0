"""本地回显线路模拟器：UDP 回显服务 + HTTP 控制口。

可模拟三种线路行为：
- 超长丢包：载荷超过 ``max_size`` 字节的包直接丢弃；
- 回包延迟：收到包后延迟 ``delay_ms`` 毫秒再回显；
- 断线：``down`` 为真时丢弃所有包。

回包先进入**待发队列**，再按收到包时定下的发送时刻（``收到时刻 + delay_ms``）
先到期先发（EDF）。队列容量由 ``total_slots``（总槽位）和 ``short_reserved``
（短包保留槽位）在线控制：
- 载荷不超过 :data:`SHORT_PAYLOAD_MAX` 字节的包可占任意空槽；
- 长包最多占 ``total_slots - short_reserved`` 个槽位；
- 额度不足时丢弃新包，并累计到 ``dropped_quota``。
「断线」「超长丢包」仍在入队前判定，与额度判定互不影响。

延迟回包由一个固定数量的调度定时器驱动（见 :data:`MAX_ACTIVE_TIMERS`），
活跃定时器数与队列容量无关；发送调用失败同样释放槽位。

行为以**收到包那一刻**的配置为准（延迟期间改配置不影响已入队的包）。
运行方式：``python -m echo.server``（参数走环境变量，见文件底部 main）。
"""
from __future__ import annotations

import asyncio
import heapq
import os
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from app.config import MAX_UDP_PAYLOAD

#: 短包判定阈值：UDP 载荷不超过该字节数即为短包，可占任意空槽。
SHORT_PAYLOAD_MAX = 64

#: 每条线路同时活跃的回包调度定时器上限。所有待发包共用一个定时器，
#: 定时器数量与队列容量无关。
MAX_ACTIVE_TIMERS = 1

DEFAULT_TOTAL_SLOTS = 64
DEFAULT_SHORT_RESERVED = 8


@dataclass
class LineConfig:
    max_size: int = MAX_UDP_PAYLOAD  # 超过即丢（模拟超长丢包）
    delay_ms: int = 0                # 回包延迟
    down: bool = False               # 断线
    total_slots: int = DEFAULT_TOTAL_SLOTS      # 待发队列总槽位
    short_reserved: int = DEFAULT_SHORT_RESERVED  # 预留给短包的槽位


@dataclass
class LineStats:
    received: int = 0
    echoed: int = 0
    dropped_oversize: int = 0
    dropped_down: int = 0
    dropped_quota: int = 0   # 因待发额度不足而丢弃的包数
    send_failed: int = 0     # 发送调用失败的包数（槽位仍会释放）
    # 以下为队列实时状态，由 EchoQueue 维护：
    pending: int = 0         # 待发总数
    long_pending: int = 0    # 待发长包数
    short_pending: int = 0   # 待发短包数
    active_timers: int = 0   # 当前活跃回包定时器数（<= MAX_ACTIVE_TIMERS）
    timer_bound: int = MAX_ACTIVE_TIMERS

    def reset_counters(self) -> None:
        """清零累计统计，保留队列实时状态。"""
        self.received = 0
        self.echoed = 0
        self.dropped_oversize = 0
        self.dropped_down = 0
        self.dropped_quota = 0
        self.send_failed = 0


class EchoQueue:
    """延迟回包待发队列：EDF 调度、槽位额度控制、固定数量定时器。

    ``send`` 为实际发送回调；抛异常视为发送失败，但槽位照样释放。
    """

    def __init__(self, cfg: LineConfig, stats: LineStats, send) -> None:  # noqa: ANN001
        self.cfg = cfg
        self.stats = stats
        self._send = send
        # (发送时刻, 入队序号, 载荷, 对端地址)；序号保证同一时刻的先后稳定。
        self._heap: list[tuple[float, int, bytes, tuple]] = []
        self._seq = 0
        self._handle: asyncio.TimerHandle | None = None
        self._due: float | None = None

    @property
    def pending(self) -> int:
        return self.stats.pending

    @property
    def long_limit(self) -> int:
        """长包可占用的最大槽位数。"""
        return max(self.cfg.total_slots - self.cfg.short_reserved, 0)

    def can_accept(self, size: int) -> bool:
        """额度判定：先看总槽位，再按长短包看各自额度。"""
        if self.pending >= self.cfg.total_slots:
            return False
        if size > SHORT_PAYLOAD_MAX and self.stats.long_pending >= self.long_limit:
            return False
        return True

    def enqueue(self, data: bytes, addr, send_at: float) -> bool:  # noqa: ANN001
        """按 ``send_at`` 入队；额度不足则丢弃新包并计数。"""
        if not self.can_accept(len(data)):
            self.stats.dropped_quota += 1
            return False
        self._seq += 1
        heapq.heappush(self._heap, (send_at, self._seq, data, addr))
        self.stats.pending += 1
        if len(data) <= SHORT_PAYLOAD_MAX:
            self.stats.short_pending += 1
        else:
            self.stats.long_pending += 1
        self._ensure_timer()
        return True

    def _ensure_timer(self) -> None:
        """只保有一个调度定时器；活跃数恒 <= MAX_ACTIVE_TIMERS。

        若新入队包的发送时刻早于当前定时器（例如刚把延迟改小），
        则把定时器提前；旧定时器先撤销，活跃数始终不超过 1。
        """
        if not self._heap:
            return
        due = self._heap[0][0]
        if self._handle is not None and self._due is not None and self._due <= due:
            return
        if self._handle is not None:
            self._handle.cancel()
        self._due = due
        self._handle = asyncio.get_running_loop().call_at(due, self._drain)
        self.stats.active_timers = 1

    def _pop_due(self, now: float) -> tuple[bytes, tuple] | None:
        if not self._heap or self._heap[0][0] > now:
            return None
        _, _, data, addr = heapq.heappop(self._heap)
        self.stats.pending -= 1
        if len(data) <= SHORT_PAYLOAD_MAX:
            self.stats.short_pending -= 1
        else:
            self.stats.long_pending -= 1
        return data, addr

    def _drain(self) -> None:
        self._handle = None
        self._due = None
        self.stats.active_timers = 0
        now = asyncio.get_running_loop().time()
        while (item := self._pop_due(now)) is not None:
            data, addr = item
            # 先释放槽位再发送：发送失败也腾出额度。
            try:
                self._send(data, addr)
                self.stats.echoed += 1
            except Exception:  # noqa: BLE001 - 对端消失等，模拟器不因此崩溃
                self.stats.send_failed += 1
        self._ensure_timer()

    def close(self) -> None:
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
            self._due = None
            self.stats.active_timers = 0


class EchoProtocol(asyncio.DatagramProtocol):
    """逐字节回显；入队前按收到时刻的配置决定丢包，回包按到期时刻发送。"""

    def __init__(self, cfg: LineConfig, stats: LineStats) -> None:
        self.cfg = cfg
        self.stats = stats
        self.transport: asyncio.DatagramTransport | None = None
        self.queue = EchoQueue(cfg, stats, self._send)

    def connection_made(self, transport) -> None:  # noqa: ANN001
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001
        self.stats.received += 1
        # 原有判定顺序：先断线，再超长，最后才看待发额度。
        if self.cfg.down:
            self.stats.dropped_down += 1
            return
        if len(data) > self.cfg.max_size:
            self.stats.dropped_oversize += 1
            return
        send_at = asyncio.get_running_loop().time() + self.cfg.delay_ms / 1000
        self.queue.enqueue(data, addr, send_at)

    def _send(self, data: bytes, addr) -> None:  # noqa: ANN001
        if self.transport is None:
            raise RuntimeError("UDP transport 未就绪")
        self.transport.sendto(data, addr)


class ConfigPatch(BaseModel):
    max_size: int | None = Field(default=None, ge=0, le=MAX_UDP_PAYLOAD)
    delay_ms: int | None = Field(default=None, ge=0, le=60_000)
    down: bool | None = None
    total_slots: int | None = Field(default=None, ge=0, le=1_000_000)
    short_reserved: int | None = Field(default=None, ge=0, le=1_000_000)


def create_echo_app(
    line_name: str,
    udp_host: str,
    udp_port: int,
    max_size: int = MAX_UDP_PAYLOAD,
    delay_ms: int = 0,
    down: bool = False,
    total_slots: int = DEFAULT_TOTAL_SLOTS,
    short_reserved: int = DEFAULT_SHORT_RESERVED,
) -> FastAPI:
    """构造一条回显线路：控制口随 HTTP 服务启动，UDP 口在 lifespan 内绑定。"""
    cfg = LineConfig(
        max_size=max_size,
        delay_ms=delay_ms,
        down=down,
        total_slots=total_slots,
        short_reserved=short_reserved,
    )
    stats = LineStats()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        loop = asyncio.get_running_loop()
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: EchoProtocol(cfg, stats), local_addr=(udp_host, udp_port)
        )
        app.state.protocol = protocol
        app.state.udp_port = transport.get_extra_info("sockname")[1]
        try:
            yield
        finally:
            protocol.queue.close()  # type: ignore[attr-defined]
            app.state.protocol = None
            transport.close()

    app = FastAPI(title=f"回显线路 {line_name}", lifespan=lifespan)
    app.state.cfg = cfg
    app.state.stats = stats
    app.state.line_name = line_name
    app.state.protocol = None  # lifespan 启动后指向实际协议实例

    @app.get("/health")
    async def health() -> dict:
        return {"ok": True, "line": line_name, "udp_port": app.state.udp_port}

    @app.get("/config")
    async def get_config() -> dict:
        return {"line": line_name, **asdict(cfg)}

    @app.post("/config")
    async def set_config(patch: ConfigPatch) -> dict:
        updates = patch.model_dump(exclude_none=True)
        proposed_total = updates.get("total_slots", cfg.total_slots)
        proposed_reserved = updates.get("short_reserved", cfg.short_reserved)
        proposed_long_limit = max(proposed_total - proposed_reserved, 0)
        if proposed_reserved > proposed_total:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"短包保留数 {proposed_reserved} 不能超过总槽位 {proposed_total}，"
                    "本次修改被整体拒绝"
                ),
            )
        if stats.pending > proposed_total:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"当前待发 {stats.pending} 个包已超过拟设总槽位 {proposed_total}，"
                    "本次修改被整体拒绝"
                ),
            )
        if stats.long_pending > proposed_long_limit:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"当前待发长包 {stats.long_pending} 个已超过拟设长包额度 "
                    f"{proposed_long_limit}（总槽位 {proposed_total} - 短包保留 "
                    f"{proposed_reserved}），本次修改被整体拒绝"
                ),
            )
        for key, value in updates.items():
            setattr(cfg, key, value)
        return {"line": line_name, **asdict(cfg)}

    @app.get("/stats")
    async def get_stats() -> dict:
        return {"line": line_name, **asdict(stats)}

    @app.post("/stats/reset")
    async def reset_stats() -> dict:
        stats.reset_counters()
        return {"line": line_name, **asdict(stats)}

    return app


def main() -> None:
    import uvicorn

    app = create_echo_app(
        line_name=os.environ.get("LINE_NAME", "line"),
        udp_host=os.environ.get("UDP_HOST", "0.0.0.0"),
        udp_port=int(os.environ.get("UDP_PORT", "9001")),
        max_size=int(os.environ.get("MAX_SIZE", str(MAX_UDP_PAYLOAD))),
        delay_ms=int(os.environ.get("DELAY_MS", "0")),
        down=os.environ.get("DOWN", "").lower() in {"1", "true", "yes"},
        total_slots=int(os.environ.get("TOTAL_SLOTS", str(DEFAULT_TOTAL_SLOTS))),
        short_reserved=int(
            os.environ.get("SHORT_RESERVED", str(DEFAULT_SHORT_RESERVED))
        ),
    )
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("CTRL_PORT", "9101")),
        log_level=os.environ.get("LOG_LEVEL", "info"),
    )


if __name__ == "__main__":
    main()
