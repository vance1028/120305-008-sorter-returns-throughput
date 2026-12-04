# 实现说明：回流计件与峰时承诺（分拣单办理 + 独立设备接入）

本目录在既有 `tools/station.mjs` 资料替身（TCP 逐行 JSON 协议）之上，用零依赖 Node.js 24 ESM 实现了题目要求的两套服务：

- **分拣单办理服务** `src/order-service.mjs`（库入口 `src/http-server.mjs` + `src/engine.mjs` + `src/allocator.mjs`）：工单/实物/格口/笼车/交接窗口/客户承诺的状态机与业务规则，HTTP+JSON API 与中文值班控制台 `public/console.html`。
- **独立设备接入服务** `src/device-access.mjs`（`src/gateway.mjs` + `src/protocol.mjs`）：以资料协议客户端身份连接一个或多个本地合成终端，按流分页、游标检查点、断连重连续读、`stream#id` 去重，把读头/分拣线/班组三通道来件汇入办理服务（进程内引擎或 HTTP `/api/events`）。

所有设备、工位、订单、包号均为 `inputs.json` 中的合成数据；**服务不连接也不控制任何真实输送带**。

## 1. 进程与数据流

```
读头终端(station: sorter)        ┐
分拣线终端(station: line 流)    ├── TCP 行协议 read/submit ──> DeviceGateway ──HTTP /api/events──> OrderService(engine)
班组终端(station: team 流)      ┘        游标/检查点/重连/去重                                   │
                                                                                              ├─ HTTP API ──> 值班控制台 public/console.html
资料替身 tools/station.mjs（也可用 tools/split-channels.mjs 拆成三个终端文件）                  └─ cell-cleared 通知 ──submit──> 对端终端/通知板
                                                                                              
场景/验收：tools/demo.mjs 与 test/*.test.mjs 通过 StationClient 经真实 TCP 读取 inputs.json，
按 README 规定的“t=11 决策切片 + 各自 replay after（数组顺序）”驱动同一套 API。
```

协议细节（与 `tools/station.mjs` 和 `test/station.test.mjs` 完全一致）：

- 请求：`{"op":"read","stream":"sorter","cursor":0,"size":100}` →
  `{"kind":"page","stream":"sorter","next":5,"end":true,"records":[...]}`；`size` 1..100，游标为从 0 开始的数组位置，**不是业务时间**；一次读页不推进其他连接。
- 指令：`{"op":"submit","id":"x","data":{...}}` → `{"kind":"receipt","id":"x"}`；收讫只代表消息到达终端，业务行为只由对应来件证明。
- 既有测试 `test/station.test.mjs` 原样保留并持续通过。

## 2. 三通道与流映射

| 来源 | 协议流（inputs.json 键） | 关键记录 | 引擎处理 |
| --- | --- | --- | --- |
| 读头 | `sorter` | `passed`（旧光电：unit/boot/slot 格序+脉冲）、`diverterAck`（闸门应答+route）、`return`（回流带带包号）、`read`（新读头实际包号，本实现扩展识别） | 脉冲→格循环负载；匿名脉冲关联实物（同格循环复用优先，否则同线+时间邻近+格序+boot 打分）；重复脉冲/两个读头只算一个实物 |
| 分拣线 | `lines` `entry` `chutes` `cages` `dockSlots` | 线拓扑与槽位、`placed/waiting/ready-for-dock`、`full/docked`、笼车受理与容量、交接窗口 span/uses/shift | 线体容量、实物轨迹、**唯一权威交接证据**、窗口配额与笼车兼容 |
| 班组 | `orders` `commitments` `manual` `allocatorFacts` | 工单与合包要求、承诺期限/迟交约定、`lift` 人工捞取、`operator-held/ready-together/fallback-can-offer/exception-handling-available`，以及 replay 中的 `accepted-slot/fallback-accepted/missed-window/refund-accepted/docked/next-entry-request` | 保管链、成组就绪、位置占用、改约（提议 vs 客户确认）、逾期/补偿、投放请求双状态应答、清格通知 |

`replays` 是两个互斥的后续场景信封（`group-in-east` / `independent-in-east`），不作为实时流直接入账；运行器按选定分支取其 `after`，**严格按数组顺序**追加（`gb5` 在 `gb4` 之前办理），且不与原历史 `d2` 混用。

## 3. 核心业务规则与代码位置

| 规则 | 实现 | 验收 |
| --- | --- | --- |
| 窗口终点不含 `[start,end)`，t===end 即窗外（ga3@14=missed） | `src/domain.mjs#inHalfOpen`；`engine.orderView/#settlement` | `test/engine.test.mjs` 半开窗口用例；两分支 E2E |
| 完成量/计费只认独立笼车交接（`docked` 含 cage+idIn）；闸门应答、满格、passed 脉冲、receipt 均不计 | `engine.#applyDocked`、`orderView/#settlement`（按去重实物件） | 引擎“d2 只计 P1”用例；E2E 两分支计费断言 |
| 两个读头/重复脉冲不两次计费；同格跨 boot 循环重用不混轮 | `engine.#handleSignal/#attributePulse`（cell 键 `line#slot#boot`，同循环已归属直接复用，boot 不符强惩罚） | 脉冲去重用例、HTTP 新订单跨循环用例 |
| 断连补来的旧脉冲保留证据但不复活已清除负载 | `engine.#handleSignal` cleared-cell late 分支（`lateEvidenceIds`、`pulses[].late`） | “g5 不复活负载”用例；网关重连测试 |
| 回流归属未知：未知格仍占实际槽位，但不把整条线判满 | `engine.lineAvailability`（cellUnits.unknown + 负载数 vs `lines.slots`） | 未明格用例（loop 1/3 仍可进） |
| 操作员实捞未明包：登记新一轮交接、保管人、清格通知（说明原未明格哪部分已清），并可 submit 给另一处 | `engine.registerManualLift`（round/notice/custody/capacity 释放）；`gateway.publishNoticeToPeers` | 引擎用例 + demo 对端终端收包断言 |
| 线体可进与笼车可收是两套状态 | `engine.lineAvailability` / `dockView` / `intakeAvailability`（永不合并布尔） | 多组容量断言；控制台④⑤两个面板 |
| 一个交接窗口一个时窗只接一张订单（`dockSlots.uses=1`）；`accepted-slot` 占位置，冲突拒绝 | `engine.reserveSlot`（配额、占用者明细、幂等再确认） | 跨班/一窗一单用例；E2E ga1/gb1 |
| 跨班次持久：接替班不能凭换笼车重新许诺；同单换笼车→`ACCEPTANCE_BOUND_ACROSS_SHIFTS`，异单→`DOCK_WINDOW_OCCUPIED` | `engine.reserveSlot` + `changeShift` | 引擎跨班用例；demo cross-shift 4 项 |
| 成组单必须同班次一次交齐；部分交接（d2）如实记 1/2 | `orderView.groupHandover/groupSameShift`；`#applyDocked` 允许部分证据并标 conflict | d2 核对；两分支 ga2/gb4 成组断言 |
| 改约：`a5` 仅提议；`gb3 fallback-accepted` 才生成新安排并占西点；原承诺留历史 | `engine.offerFallback/acceptFallback`（primary→superseded + amendment） | 改约历史用例；branch B 11 项断言 |
| 独立件过原窗且 `fallbackAllowed=false` → 失去本次交接，只能退款补偿 | `markWindowMissed/addRefund`；`acceptFallback` 抛 `FALLBACK_NOT_ALLOWED` | Q2 用例；branch A ga3/ga4 |
| 下一次投放请求返回“线体可用量（实际占用）+ 交接/承诺位置”双答案并留痕 | `engine.registerEntryRequest/intakeAvailability` | ga5/gb5 断言（go + none-compliant） |
| 值班员调整后可查：承诺占位、人工实物保管人、成组未齐暂存 | `engine.snapshot`（acceptances/custody/staging/inTransit/handovers/orderView.missing） | E2E 快照断言；控制台②⑥⑦⑧ |
| 事件幂等与定义修订：事件流 `stream#id` 去重；定义流同 id upsert（笼车/窗口临时调整） | `engine.applyRaw` | 幂等用例；网关 33 条汇入；demo C2B 调整 |

## 4. HTTP API（办理服务，默认仅监听 127.0.0.1）

启动：`npm run serve`（= `node src/order-service.mjs --port 3210 --seed inputs.json`，以 t=11 决策切片播种）或 `node src/order-service.mjs [--port 0] [--host 127.0.0.1] [--seed inputs.json]`；启动后 stdout 输出 `{"port":...,"url":"http://127.0.0.1:<port>",...}`，浏览器打开 `url/` 即中文值班控制台。

查询：

- `GET /api/health`
- `GET /api/state` — 全量快照（订单视图、线体容量、窗口/笼车、实物、保管、暂存、在途、交接证据、占用、安排、通知、请求、事件日志、归约错误）
- `GET /api/orders` · `GET /api/orders/:id` — 含 delivered/missing、`groupHandover`、arrangements 历史、settlement 计件依据
- `GET /api/parcels/:id` — 轨迹、脉冲证据、保管人、交接记录、新一轮
- `GET /api/capacity?line=main&at=11&order=Q1` — 线体维度 + 各交接窗口维度的双状态可用量
- `GET /api/decision?at=11` — 两个可行分配取舍、推荐、保留成组位置期间独立件去处
- `GET /api/notices` · `GET /api/event-log`

动作（POST JSON；业务冲突返回 409 + `code`）：

- `POST /api/orders` `{id,mustGroup,parcels,window,qty,commitment?}` — 以新订单开始
- `POST /api/events` `{stream,record}` 或 `{events:[{stream,record}]}` — 三通道/回放来件统一入口（网关即用此口）
- `POST /api/manual-lift` `{slot,line?,boot?,parcel?,holder?,at?}` — 人工捞取 + 新一轮 + 清格通知
- `POST /api/reservations` `{orderId,dockId,cageId?,at,shift?,by?}` — 保留交接位置（accepted-slot）
- `POST /api/fallback/offer` / `POST /api/fallback/accept` — 提议 / 客户确认改约
- `POST /api/handovers` `{orderId,cageId,idIn,at,dockId?,shift?}` — 登记权威笼车交接（强校验）
- `POST /api/shift-change` `{fromShift,toShift,at,by}`
- `POST /api/entry-request` `{orderId,line,at}` — 下一次投放请求，返回双状态应答
- `POST /api/reset` · `POST /api/reseed`

错误码：`UNKNOWN_DOCK/UNKNOWN_ORDER/UNKNOWN_LINE/UNKNOWN_PARCEL`、`BAD_*`（400）、`DOCK_WINDOW_OCCUPIED`、`CAGE_NOT_AT_DOCK`、`CAGE_ORDER_NOT_ACCEPTED`、`NO_COMPATIBLE_CAGE`、`WINDOW_CLOSED`、`ACCEPTANCE_BOUND_ACROSS_SHIFTS`、`FALLBACK_NOT_ALLOWED`、`CUSTOMER_ACCEPTANCE_REQUIRED`、`HANDOVER_OUTSIDE_DOCK_SPAN`、`DUPLICATE_PARCEL_DELIVERY`（记录在交接 conflicts）等。

## 5. 运行与验收

```bash
npm test                 # 21 个 node:test 用例（含原有 station 协议测试），零依赖
npm run demo             # 端到端演示：两个 replay 分支 + d2 核对 + 未明格清格 + 跨班拒许，全断言通过退出 0
npm run station -- 4101  # 启动资料替身（第二个参数为端口；默认随机端口并打印 {"port":...}）
npm run split            # 把 inputs.json 拆到 .tmp/channels/{readheads,line,team}.json
npm run serve            # 启动办理服务 + 控制台（3210，播种 t=11 切片）
npm run gateway          # 按 gateway.config.example.json 连接 4101 单终端的三组流并转发到 :3210
```

三终端拆分部署（已在本机以子进程联调验证）：

```bash
node tools/split-channels.mjs inputs.json .tmp/channels
node tools/station.mjs .tmp/channels/readheads.json 4111 &
node tools/station.mjs .tmp/channels/line.json      4112 &
node tools/station.mjs .tmp/channels/team.json       4113 &
node src/order-service.mjs --port 3210 &            # 空库，由网关汇入
node src/device-access.mjs --config gateway.config.split.example.json
```

网关特性：每 `(station,stream)` 独立游标；页处理成功后才提交检查点（内存或 `checkpointFile` JSON）；连接失败按 `reconnectMs` 重连并从游标续读；`stream#id` 去重；`DeviceGateway` 也可直接挂进程内 `SortingOrderEngine` 或用 `onRecord` 回调。

测试文件：

- `test/station.test.mjs` — 既有资料协议替身测试（未改动）。
- `test/engine.test.mjs` — 纯领域规则 11 例（窗口、关联去重、晚脉冲、未明格、跨班、改约、幂等、新单）。
- `test/gateway.test.mjs` — 协议分页/提交、三拆分终端经 TCP+HTTP 汇入、拒绝端口重连续读。
- `test/scenario.test.mjs` — 两分支协议驱动 E2E、d2 核对、HTTP 新订单全生命周期、CLI `--seed` 冒烟、控制台页面。

`tools/demo.mjs` 与 `test/scenario.test.mjs` 共用 `src/scenario-runner.mjs` 的同一套分支评估断言（`evaluateBranch`/`evaluateHistoryReconcile`），因此演示输出的 ✅ 与自动化验收同源。

## 6. 关键建模取舍

1. **决策切片 vs 到达顺序**：接入层严格按到达顺序归约且永不丢弃乱序/补来证据；场景决策按 README 规定取 `at<=11` 的决策前资料并以业务时间稳定合并（同时刻入线先于脉冲），得到 coherent 的 t=11 现场。两种顺序都有测试覆盖。
2. **`dockSlots.uses`** 解释为该窗口时段的交接配额（本资料均为 1，对应“一个时窗只允许交接一张订单”）；实际占用以 `accepted-slot`/`docked` 来件为准，`a1.acceptedOrder=null` 佐证东点决策时空闲。
3. **容量两层**：线体容量来自当前 boot 循环中未释放的格单元 + 未挂格在线实物（`lines.slots`）；笼车/窗口可收来自 span 半开、配额占用、笼车受理与余格。投放请求同时返回两者，不做合成布尔。
4. **计件口径**：结算只统计“有效安排窗口内、去重后的笼车交接实物”；同一包多条交接证据只计一次并保留冲突标记；退款是商业补偿，不冲减交接计件。
5. **时间**：全部使用资料中的抽象整数时钟；动作未给 `at` 时取引擎已见最大 `at`。
