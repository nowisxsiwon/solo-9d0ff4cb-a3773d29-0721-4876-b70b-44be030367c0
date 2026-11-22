#!/usr/bin/env python3
"""待发积压/短包保留专项端到端核对（仅用标准库）。

对应验收场景：
1. 长包占满普通槽：短包保留位只留给短包，长包额度用尽即丢弃；
2. 积压时调额度：待发数/长包数超过拟设额度 → 整次修改被拒绝（409），配置不变；
3. 改延迟后的回包顺序：已入队包沿用收包时定下的发送时刻，先到期的先发；
4. 发送失败也腾槽（由单元测试覆盖，这里核对统计口径）；
5. 线路统计里能看到待发数与额度丢弃数。

用法：
    python3 scripts/e2e_queue.py --base http://127.0.0.1:8000
    # 线路 UDP/控制口默认取 compose 映射：a=9001/9101, b=9002/9102
    # 也可 --line a --udp 127.0.0.1:9001 覆盖；控制口从主服务配置代理透传即可。
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import time
import urllib.error
import urllib.request

RESULTS: list[tuple[bool, str, str]] = []


def api(base: str, method: str, path: str, body: dict | None = None):
    req = urllib.request.Request(
        base + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, raw.decode(errors="replace")


def check(name: str, ok: bool, detail: str = "") -> None:
    RESULTS.append((ok, name, detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def line_info(base: str, name: str) -> dict:
    _, lines = api(base, "GET", "/api/lines")
    return {l["name"]: l for l in lines}[name]


def line_stats(base: str, name: str) -> dict:
    return line_info(base, name)["stats"]


def reset_stats(base: str, name: str) -> None:
    """清空累计统计；重置口直接走线路控制口（/api/lines 已给出 ctrl_url）。"""
    api(line_info(base, name)["ctrl_url"], "POST", "/stats/reset", {})


def wait_pending_zero(base: str, name: str, timeout_s: float = 5.0) -> int:
    deadline = time.time() + timeout_s
    stats = line_stats(base, name)
    while time.time() < deadline and stats["pending"] > 0:
        time.sleep(0.02)
        stats = line_stats(base, name)
    return stats["pending"]


def make_sender(host: str, port: int):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((host, 0))
    sock.settimeout(0.25)

    def send(payload: bytes) -> None:
        sock.sendto(payload, (host, port))

    return sock, send


def recv_all(sock: socket.socket, window_s: float) -> list[tuple[float, bytes]]:
    got: list[tuple[float, bytes]] = []
    deadline = time.time() + window_s
    while True:
        remaining = deadline - time.time()
        if remaining <= 0:
            return got
        sock.settimeout(remaining)
        try:
            data, _ = sock.recvfrom(70_000)
        except socket.timeout:
            return got
        got.append((time.time(), data))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--line", default="a")
    parser.add_argument("--udp", default="127.0.0.1:9001")
    args = parser.parse_args()
    base = args.base.rstrip("/")
    line = args.line
    host, udp_port = args.udp.rsplit(":", 1)
    udp_port = int(udp_port)
    print(f"目标服务: {base}  线路 {line} @ {host}:{udp_port}\n")

    sock, send = make_sender(host, udp_port)
    try:
        print("== 0. 恢复默认并清统计 ==")
        status, _ = api(base, "POST", f"/api/lines/{line}/config",
                        {"down": False, "max_size": 4000, "delay_ms": 0,
                         "total_slots": 64, "short_reserved": 8})
        check("配置恢复默认", status == 200)
        reset_stats(base, line)
        recv_all(sock, 0.2)  # 排空历史回包

        print("== 1. 长包占满普通槽，短包保留位只给短包 ==")
        status, cfg = api(base, "POST", f"/api/lines/{line}/config",
                          {"delay_ms": 400, "total_slots": 6, "short_reserved": 2,
                           "max_size": 4000})
        check("设置 total_slots=6 short_reserved=2",
              status == 200 and cfg["total_slots"] == 6 and cfg["short_reserved"] == 2)
        # 长包额度 = 6-2 = 4：连发 7 个长包，应只收 4、丢 3。
        for _ in range(7):
            send(b"L" * 100)
        # 短包可占剩余 2 个总槽位：连发 4 个短包，应只收 2、丢 2。
        for _ in range(4):
            send(b"S" * 40)
        time.sleep(0.1)
        stats = line_stats(base, line)
        check("待发 6（长 4 + 短 2）",
              stats["pending"] == 6 and stats["long_pending"] == 4
              and stats["short_pending"] == 2,
              f"pending={stats['pending']} long={stats['long_pending']} "
              f"short={stats['short_pending']}")
        check("额度不足丢弃 5 个", stats["dropped_quota"] == 5,
              f"dropped_quota={stats['dropped_quota']}")
        check("活跃定时器数 <= 上限 1",
              stats["active_timers"] <= stats["timer_bound"] == 1,
              f"active_timers={stats['active_timers']} bound={stats['timer_bound']}")
        replies = recv_all(sock, 1.2)
        kinds = [d[:1] for _, d in replies]
        check("4 个长包 + 2 个短包准时回显",
              kinds.count(b"L") == 4 and kinds.count(b"S") == 2,
              f"L={kinds.count(b'L')} S={kinds.count(b'S')}")

        print("== 2. 积压时调额度：超过拟设额度整次拒绝 ==")
        reset_stats(base, line)
        api(base, "POST", f"/api/lines/{line}/config",
            {"delay_ms": 800, "total_slots": 6, "short_reserved": 0})
        for _ in range(5):
            send(b"X" * 100)
        time.sleep(0.1)
        stats = line_stats(base, line)
        check("积压 5 个长包", stats["pending"] == 5 and stats["long_pending"] == 5,
              f"pending={stats['pending']}")
        status, body = api(base, "POST", f"/api/lines/{line}/config",
                           {"total_slots": 4})
        check("总槽位降到 4（< 待发 5）被拒绝",
              status == 409 and "拒绝" in str(body.get("detail")),
              f"status={status} detail={body.get('detail')}")
        status, body = api(base, "POST", f"/api/lines/{line}/config",
                           {"total_slots": 6, "short_reserved": 2})
        check("长包额度降到 4（< 待发 5）被拒绝",
              status == 409 and "长包" in str(body.get("detail")),
              f"status={status} detail={body.get('detail')}")
        _, lines = api(base, "GET", "/api/lines")
        cfg = {l["name"]: l for l in lines}[line]
        check("拒绝后配置保持原值",
              cfg["config"]["total_slots"] == 6 and cfg["config"]["short_reserved"] == 0,
              f"total_slots={cfg['config']['total_slots']} "
              f"short_reserved={cfg['config']['short_reserved']}")
        status, _ = api(base, "POST", f"/api/lines/{line}/config",
                        {"short_reserved": 1})
        check("只改保留数且额度过得去 → 允许", status == 200, f"status={status}")
        recv_all(sock, 1.2)
        reset_stats(base, line)

        print("== 3. 改延迟后：已入队包沿用原发送时刻，先到期先发 ==")
        api(base, "POST", f"/api/lines/{line}/config",
            {"delay_ms": 400, "total_slots": 64, "short_reserved": 0, "max_size": 4000})
        send(b"first-400ms")
        time.sleep(0.05)
        # 把延迟改小到 0：已入队包仍应在 ~400ms 时发出，新包立即发出。
        api(base, "POST", f"/api/lines/{line}/config", {"delay_ms": 0})
        send(b"second-0ms")
        replies = recv_all(sock, 1.0)
        order = [d.decode() for _, d in replies]
        check("改延迟后新包先回、旧包按原时刻后回",
              order[:2] == ["second-0ms", "first-400ms"], f"order={order}")

        print("== 4. 断线/超长仍先于额度判定 ==")
        api(base, "POST", f"/api/lines/{line}/config",
            {"down": True, "delay_ms": 300, "total_slots": 1, "short_reserved": 0,
             "max_size": 100})
        reset_stats(base, line)
        send(b"D" * 50)     # 断线丢弃
        api(base, "POST", f"/api/lines/{line}/config", {"down": False})
        send(b"O" * 500)    # 超长丢弃（max_size=100）
        send(b"Q" * 500)    # 仍按超长丢弃，不占额度
        time.sleep(0.1)
        stats = line_stats(base, line)
        check("断线/超长计入各自计数，额度丢弃为 0",
              stats["dropped_down"] == 1 and stats["dropped_oversize"] == 2
              and stats["dropped_quota"] == 0,
              f"down={stats['dropped_down']} oversize={stats['dropped_oversize']} "
              f"quota={stats['dropped_quota']}")
        # 发送失败也腾槽：向已关闭的回显端口发是用例外的情形，这里核对槽位归零即可。
        left = wait_pending_zero(base, line)
        check("延迟到期后待发归零（槽位全部释放）", left == 0, f"pending={left}")

        print("== 5. 恢复默认配置 ==")
        status, cfg = api(base, "POST", f"/api/lines/{line}/config",
                          {"down": False, "max_size": 1500 if line == "a" else 4000,
                           "delay_ms": 30 if line == "a" else 80,
                           "total_slots": 64, "short_reserved": 8})
        check("恢复默认", status == 200)
    finally:
        sock.close()

    failed = [item for item in RESULTS if not item[0]]
    print(f"\n汇总: {len(RESULTS) - len(failed)}/{len(RESULTS)} 项通过")
    for _, name, detail in failed:
        print(f"  未通过: {name} {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
