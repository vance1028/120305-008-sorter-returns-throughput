# 外包分拣线的回流计件与峰时承诺

## 现场资料

lines 的 merge 为空时独立处理，slot 可被循环重用。sorter 的 passed 是通过脉冲，diverterAck 是执行器应答。chutes 的 docked 代表笼车实际交接；idIn 为扫码确认。orders 规定窗口和是否合包。manual 中 lift 表示已由人工取出物件。

slot 在一条线当前循环中有实际容量，aux 与主线无共用回流。客户窗口终点不包含在内。有身份的人工回执可释放对应侧的占用，不能凭其他包的交接算该包完成。

## 本地终端

使用 Node.js 24，所有设备、工位及订单标识均为合成数据。启动将监听回环地址的临时端口，并输出含 port 的 JSON。需要固定本地端口时使用第二个参数。多个终端可以分别启动，可从下列现场资料拆分出各自所需的数据流。

    node tools/station.mjs inputs.json
    npm test

本地通讯使用 TCP 和逐行 UTF-8 JSON。按流名读取的请求包含 op=read、stream、cursor、size。游标是从 0 开始的数组位置，页长取 1 至 100。替身回复 kind=page、stream、next、end、records。一页读取未推进其他连接，游标不是业务时间。

送入替身的指令包含 op=submit、id 和 data。终端把收到的内容写到自己的标准输出，并回 kind=receipt 及原 id。收讫仅表示消息抵达终端，业务行为及设备结果由对应来件证明。

## 同时办理的现场资料

cages 的 accepts 说明可收工单以及一次实际交接的件量。dockSlots 是笼车可使用的实物交接窗口，uses 为该窗口的交接次数。一次交接只能对应一个工单，笼车剩余格不产生第二次交接。主线和独立线的输送能力分开，末端可以共用同一个交接点。commitments 是客户已接受的办理期限与迟交约定，允许迟交的客户在实际改约时仍应看到此前约定和新的可接时间。ready-for-dock 说明已准备好到交接点，不是已交到笼车。既有 d2 是实际发生的部分交接，可用于事后回放。处理窗口选择时，先使用 en4、en5 到达而 d2 尚未到达的资料。

allocatorFacts 给同一决策时点的现场记录，到达顺序为数组顺序。ready-together 明确班组实持的件可一起交接；已收到 accepted-slot 的窗口不能被另一单占用。客户同意的改约可以给成组两件新班次，原班次承诺仍留历史。若窗口不足且暂无其他可行安排，客户可以重新确认补班或退款，结果须区分原承诺和补救。replays 为两个可分别使用的后续现场来件，不同时发生，且不与原历史 d2 混用。检查时把选择前 allocatorFacts 和前序资料用于同一次决策，各自追加一组现场后续。

a5 只是可以向客户提出后续时窗，gb3 才是本次改约接受。后续来件按各数组顺序输入，gb5 在 gb4 的实际交接前办理。已有历史 d2 单独用于核对部分实交。

## 实现：分拣单办理服务与独立设备接入服务

本仓库已用 Node.js 24（零第三方依赖）实现上述资料协议之上的办理系统，完整规则追溯与 API 见 [`docs/IMPLEMENTATION.md`](docs/IMPLEMENTATION.md)。

- `src/engine.mjs`：分拣单办理核心。只认独立笼车交接计完成/计费；读头脉冲、闸门应答、满格、收讫均不计；同包多读头与同格跨 boot 循环按实物去重；断连补来的旧脉冲保留证据但不复活负载；未明回流格仍占实际槽位但不判全线满；人工捞取未明包登记新一轮交接并产出 `cell-cleared` 通知；`accepted-slot` 跨班持久，换笼车/换班不能重许；成组改约须客户 `fallback-accepted` 才生效，原承诺留史；线体可进与笼车可收分开计算。
- `src/allocator.mjs`：t=11 决策分析，给出“东点给成组 Q1（保留期间 Q2 无合规去处→退款）”与“东点给独立 Q2（Q1 经客户确认改约西点）”两个可行取舍。
- `src/protocol.mjs` / `src/gateway.mjs` / `src/device-access.mjs`：独立设备接入服务，TCP 行协议客户端、分页游标、检查点、断连重连续读、`stream#id` 去重，支持读头/分拣线/班组三个拆分终端分别接入并转发办理服务。
- `src/http-server.mjs` / `src/order-service.mjs` / `public/console.html`：值班员 HTTP API 与中文控制台（订单、双状态容量、承诺占位、保管链、暂存、通知、操作按钮）。
- `tools/demo.mjs`：用真实 TCP+HTTP 跑两个 replay 分支、d2 核对、未明格清格联动与跨班拒许，全部断言通过才退出 0。
- `test/`：`npm test` 共 21 个用例（含原有 `station.test.mjs`）。

```bash
npm test          # 全部自动化验收
npm run demo      # 端到端场景演示（中文报告）
npm run serve     # 办理服务 + 控制台：http://127.0.0.1:3210/（以 t=11 决策切片播种）
npm run demo      # 也可直接 node tools/demo.mjs
npm run split     # 拆分 readheads/line/team 三个终端资料到 .tmp/channels
```

三终端部署与网关配置示例见 `gateway.config.split.example.json` 和 `docs/IMPLEMENTATION.md` 第 5 节。所有标识与数据均为合成本地数据，不控制实际输送带。
