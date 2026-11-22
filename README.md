# UDP 线路载荷测量服务

采集线路改路后，值班员需要知道当前线路上 UDP 包还能发多大。本服务提供测量接口：
给定载荷字节数的上下限，通过**实际 UDP 收发**二分探测出范围内可用的最大值，
探测次数为 **O(log 范围宽度)**，不随范围线性增长。

自带两条可切换的本地回显线路（模拟器），可模拟**超长丢包、回包延迟、断线**；
测量期间可切线，切线立即撤下旧建议，即使切回原线路，也只接受切换后开始的测量结果。

## 组成

| 组件 | 说明 | 端口（compose 内） |
|---|---|---|
| `app` | FastAPI 测量服务（本仓库 `app/`） | `8000`（映射到宿主机） |
| `echo-a` | 回显线路 a：默认超过 1500B 丢弃、延迟 30ms | UDP `9001` / 控制口 `9101` |
| `echo-b` | 回显线路 b：默认超过 4000B 丢弃、延迟 80ms | UDP `9002` / 控制口 `9102` |

回显线路逐字节回显；超过 `max_size` 的包丢弃（超长丢包），`delay_ms` 后回包
（回包延迟），`down=true` 时全部丢弃（断线）。行为以收到包那一刻的配置为准。

### 待发积压与短包保留（模拟长延迟线路）

回包不再各自挂一个定时器，而是先进入线路的**待发队列**，再按收包时定下的
发送时刻（收包时刻 + 当时 `delay_ms`）**先到期先发**（EDF）。队列容量在线控制：

| 配置 | 含义 | 默认 |
|---|---|---|
| `total_slots` | 每条线路待发队列的总槽位数 | 64 |
| `short_reserved` | 总槽位中预留给短包的数量 | 8 |

- 载荷 **≤ 64 字节**为短包，可占任意空槽（包括保留位）；
- 长包最多占 `total_slots - short_reserved` 个槽位；
- 额度不足时**丢弃新包**，计入 `dropped_quota`；
- 原有判定顺序不变：先判断线、再判超长，最后才看待发额度；
- 已入队的包沿用收包时定下的发送时刻，事后改 `delay_ms` 不影响它们；
- 发送调用失败也立即释放槽位（计入 `send_failed`）；
- 每条线路的活跃回包定时器数恒定不超过 `MAX_ACTIVE_TIMERS`（=1，所有待发包
  共用一个调度定时器），**与队列容量无关**；
- 修改额度时若**当前待发总数 > 拟设 `total_slots`**，或**当前待发长包数 >
  拟设 `total_slots - short_reserved`**（含保留数大于总槽位），整次修改被拒绝
  （409），配置保持原值。

线路统计（`GET /api/lines` 的 `stats`）里新增：`pending`（待发总数）、
`long_pending`/`short_pending`、`dropped_quota`（额度不足丢弃数）、
`send_failed`、`active_timers`/`timer_bound`。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

无 Docker 时也可本地跑（Python 3.11+）：

```bash
pip install -r requirements.txt
LINE_NAME=a UDP_PORT=9001 CTRL_PORT=9101 MAX_SIZE=1500 DELAY_MS=30 python -m echo.server &
LINE_NAME=b UDP_PORT=9002 CTRL_PORT=9102 MAX_SIZE=4000 DELAY_MS=80 python -m echo.server &
uvicorn app.main:app --port 8000
```

## 在 /docs 上演示测量与切线

1. **测量**：`POST /api/measure`，Body `{"lower": 512, "upper": 9000}` → 202 返回测量
   任务；用返回的 `id` 调 `GET /api/measurements/{id}` 查看进度与逐包事件轨迹
   （二分过程、三次重试、最短包探活都记录在 `events` 里）。
2. **看建议**：`GET /api/recommendation` → `max_payload: 1500`（线路 a）。
3. **切线**：`POST /api/line/switch`，Body `{"line": "b"}` → 响应里
   `recommendation` 立即为 `null`；再测一次 → 线路 b 测出 `4000`。
4. **模拟断线**：`POST /api/lines/b/config`，Body `{"down": true}` → 再发起测量，
   结果 `status: undetermined`（最短包连试三次也超时），本轮不发布建议。
   `{"down": false}` 恢复。
5. **测量中切线**：先发一个宽范围测量（如 `{"lower": 512, "upper": 65507}`），
   趁 `status` 还是 `running` 时切线（可切走再切回）→ 该测量以
   `aborted`/`discarded` 结束，建议保持为 `null`，需重新测量。
6. **待发积压 / 短包保留**：`POST /api/lines/a/config`，Body
   `{"delay_ms": 400, "total_slots": 6, "short_reserved": 2}` → 长包额度 4、
   总槽位 6；此时从宿主机裸 UDP 连发多个 >64B 包与 ≤64B 包，`GET /api/lines`
   里可见 `pending`、`long_pending`、`dropped_quota`。趁积压时把 `total_slots`
   调到比 `pending` 小（或把长包额度调到比 `long_pending` 小）→ 409，配置不变。
   把 `delay_ms` 改小/改大只影响之后收到的包，已在队列里的包仍按原时刻回显。

## 测量算法与判定规则

- 在 `[lower, upper]` 上**二分**：中点可用则搜右半，不可用则搜左半。
- 某长度**连试 3 次**（次数可调）都收不到匹配回包时，不直接判死——改发范围内
  **最短包**（`lower` 字节）确认线路仍通：
  - 最短包有匹配回包 → 该长度才判为不可用；
  - 最短包连试 3 次也超时 → 返回**无法判定**（`undetermined`），本轮不发布建议。
- 回包按**内容逐字节匹配**（每包随机载荷），串台包、迟到包不计数。
- 探测次数：每轮二分最多 `3(试) + 3(探活)` 个包，总复杂度 O(log 宽度)。

## 切线语义

- 每次真实切线（目标 ≠ 当前线路）：`epoch + 1`，**立即撤下旧建议**。
- 测量启动时记录 `epoch`；测量中或发布前发现 `epoch` 变化即中止/作废。
- 因此**切回原线路也没用**：a→b→a 之后，只接受最后一次切换之后开始的测量。

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `POST /api/measure` | 发起测量（`lower`/`upper`/`timeout_ms`/`attempts`），202 返回任务 |
| `GET /api/measurements/{id}` | 测量进度、结果、逐包事件 |
| `GET /api/measurements` | 最近测量列表 |
| `GET /api/recommendation` | 当前建议（无则 `null`） |
| `GET /api/line` / `POST /api/line/switch` | 当前线路 / 切线 |
| `GET /api/lines` | 两条线路的实时配置与收发统计（含待发数/额度丢弃数） |
| `POST /api/lines/{name}/config` | 调模拟参数：`max_size`/`delay_ms`/`down`/`total_slots`/`short_reserved` |
| `POST /api/lines/{name}/stats/reset` | 清零该线路累计统计（保留待发实时状态） |
| `GET /docs` | Swagger 交互式文档 |

## 自测

```bash
pip install -r requirements-dev.txt
pytest                                  # 25 项单元/集成测试
# 对运行中的服务栈（compose 或本地）跑端到端场景：
python3 scripts/e2e.py --base http://127.0.0.1:8000
# 待发积压/短包保留专项（需要宿主机能直达回显线路的 UDP 端口）：
python3 scripts/e2e_queue.py --base http://127.0.0.1:8000 --udp 127.0.0.1:9001
```

## 实测结果（2026-11-22，本机 Python 3.11 跑完整服务栈）

- `pytest`：**25/25 通过**（引擎级 7 项 + 队列级 8 项 + API 级 10 项，含断线、
  延迟、中止、校验、额度拒绝与定时器上限）。
- `scripts/e2e.py`：**22/22 项通过**，关键数据：
  - 超长丢包：线路 a（阈值 1500）测 `[512, 9000]` → `max_payload=1500`，
    **仅发 31 个探测包**（范围宽 8489，线性需 8489 次）；
  - 宽范围 `[1, 65507]` → `1500`，**仅 40 个探测包**（线性需 65507 次），
    事件轨迹可见完整二分与最短包探活过程；
  - 断线（`down=true`）：测量返回 `undetermined`（“最短包 512B 连续3次超时，
    线路疑似中断”），旧建议保留、未发布新建议；
  - 测量中切线及 a→b→a 切回：旧测量均 `aborted`，建议立即为 `null`，
    切换后重新测量才发布；
  - 线路统计佐证：线路 a `dropped_oversize=42`，线路 b `dropped_down=12`。
- `scripts/e2e_queue.py`：**15/15 项通过**，关键数据：
  - `total_slots=6, short_reserved=2, delay_ms=400` 下连发 7 个长包 + 4 个短包 →
    `pending=6`（长 4 / 短 2），`dropped_quota=5`（长包丢 3、短包丢 2），
    最终回显 4 长 + 2 短；
  - 积压 5 个长包时把总槽位降到 4 → 409（“待发 5 个包已超过拟设总槽位 4”）；
    把长包额度降到 4 → 409（“待发长包 5 个已超过拟设长包额度 4”）；
    拒绝后配置保持原值；只改保留数且额度够 → 200；
  - 先发 400ms 延迟包、再把延迟改成 0 发新包 → 回包顺序
    `['second-0ms', 'first-400ms']`，已入队包按原发送时刻发出；
  - 断线/超长判定先于额度：`dropped_down=1`、`dropped_oversize=2`、
    `dropped_quota=0`；
  - 全程 `active_timers=1`，`timer_bound=1`；延迟到期后 `pending=0`。
- Docker 本环境不可用，`docker-compose.yml` 已做结构校验（3 个服务、命令与
  环境变量与代码一致，新增 `TOTAL_SLOTS`/`SHORT_RESERVED` 与宿主机 UDP/控制口
  映射），镜像内启动命令与本地实测命令相同。

## 余项 / 已知限制

- 测量为**单并发**（物理线路共享，避免互相干扰）；并发请求返回 409。
- 建议与测量历史只存内存，服务重启即清空；未做持久化与鉴权（内网值班工具定位）。
- 回显按全量字节比对，未做分片校验和等优化；单包最大 65507B（UDP 协议上限）。
- 大于 MTU 的 UDP 包依赖 IP 分片送达；跨真实广域网时路径可能丢分片，
  本工具面向改路后的本地回显线路验证，不替代 RFC 8899 之类的 PMTUD。
- 断线期间发起的测量返回“无法判定”后，旧建议按约定保留；如需更保守的
  “断线即撤建议”，可在 `LineManager` 增加线路健康钩子。
- 待发积压是**线路模拟器**的排队行为：超出额度的包在线路入口丢弃，不会通知
  发送方；测量客户端只能通过超时和 `/api/lines` 统计间接观察到拥塞。
- 队列额度按“包数”计，不按字节数；`short_reserved` 的短包判定阈值为固定的
  64B（未做成可配置）。延迟回包共用 1 个调度定时器，极端大量包会集中在一次
  回调里发送，可能带来毫秒级发送抖动。
