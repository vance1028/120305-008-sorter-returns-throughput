#!/usr/bin/env node
// 端到端现场演示：
//   node tools/demo.mjs [inputs.json]
// 进程内启动资料替身（tools/station.mjs，真实 TCP 行协议）与分拣单办理 HTTP 服务，
// 用协议读取资料并驱动 README 规定的两套回放分支，外加 d2 部分交接核对、
// 未明格人工捞取/清格通知、跨班换笼车拒许等硬规则。全部断言通过才以 0 退出。
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { openStation } from './station.mjs';
import { createOrderService } from '../src/http-server.mjs';
import { runProtocolBranch, evaluateHistoryReconcile } from '../src/scenario-runner.mjs';
import { DeviceGateway } from '../src/gateway.mjs';
import { DEFINITION_STREAMS, historyPartialHandover } from '../src/fixture-select.mjs';

const fixturePath = process.argv[2] || fileURLToPath(new URL('../inputs.json', import.meta.url));
const input = JSON.parse(await readFile(fixturePath, 'utf8'));

const lines = [];
function out(s = '') { lines.push(s); console.log(s); }
function section(t) { out(''); out('='.repeat(78)); out(t); out('='.repeat(78)); }
function printChecks(checks) {
  let pass = 0;
  for (const c of checks) {
    out(`${c.ok ? '  ✅' : '  ❌'} ${c.name}${c.ok ? '' : `\n       详情：${c.detail}`}`);
    if (c.ok) pass += 1;
  }
  return { pass, total: checks.length };
}

function listen(server, port = 0, host = '127.0.0.1') {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => resolve({ host, port: server.address().port }));
  });
}

// 1) 资料替身（读头/分拣线/班组共用的合成终端）
const stationPackets = [];
const station = openStation(input, packet => stationPackets.push(packet));
const endpoint = await listen(station);
out(`[启动] 资料协议替身 station 在 tcp://${endpoint.host}:${endpoint.port}（逐行 JSON）`);

// 2) 办理服务
const service = createOrderService();
const api = await service.listen(0, '127.0.0.1');
out(`[启动] 分拣单办理服务在 ${api.baseUrl}（值班控制台：${api.baseUrl}/）`);

// 3) 两个回放分支
const totals = [];
for (const branchId of ['group-in-east', 'independent-in-east']) {
  section(`场景分支：${branchId}（决策 t=11，之后追加该 replay 的 after，数组顺序）`);
  await fetch(`${api.baseUrl}/api/reset`, { method: 'POST' });
  const result = await runProtocolBranch({ endpoint, apiBase: api.baseUrl, branchId });
  out(`  决策分析推荐：${result.decision.recommendation}`);
  out(`  决策前资料 ${result.seedCount} 条；事件流累计 ${result.snapshot.counts.events} 条；接入错误 ${result.snapshot.counts.ingestErrors}`);
  const r = printChecks(result.checks);
  totals.push({ branch: branchId, ...r });
  if (!result.allPassed) {
    out('  决策两选项：');
    for (const res of result.decision.resolutions) out(`    - ${res.id} feasible=${res.feasible}`);
  }
}

// 4) d2 原历史单独核对
section('原历史 d2 单独核对：部分笼车交接只计 P1，P2 是未交份额');
await fetch(`${api.baseUrl}/api/reset`, { method: 'POST' });
for (const stream of DEFINITION_STREAMS) {
  for (const record of input[stream] ?? []) {
    await fetch(`${api.baseUrl}/api/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ stream, record }) });
  }
}
const d2 = historyPartialHandover(input);
await fetch(`${api.baseUrl}/api/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ stream: 'chutes', record: d2 }) });
let snap = await (await fetch(`${api.baseUrl}/api/state`)).json();
totals.push({ branch: 'history-d2', ...printChecks(evaluateHistoryReconcile(snap)) });

// 5) 未明格人工捞取 + 清格通知 + 另一处联动
section('硬规则：归属未明回流格仍占负载但不判全线满；实捞后登记新一轮交接并通知另一处');
await fetch(`${api.baseUrl}/api/reset`, { method: 'POST' });
await service.seedFromFile(fixturePath);
const post = async (p, body) => {
  const res = await fetch(`${api.baseUrl}${p}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  const j = await res.json();
  if (!res.ok) {
    const err = new Error(`${p} -> ${res.status} ${j.code} ${j.error}`);
    err.code = j.code;
    err.details = j.details;
    throw err;
  }
  return j;
};
await post('/api/events', { stream: 'sorter', record: { id: 'demo-unknown-pulse', kind: 'passed', unit: 'loop', boot: 'u2', slot: 1, at: 12 } });
let loopCap = await (await fetch(`${api.baseUrl}/api/capacity?line=loop&at=12`)).json();
out(`  未明脉冲入账后 loop 负载 ${loopCap.line.occupiedSlots}/${loopCap.line.capacitySlots}，canEnter=${loopCap.line.canEnter}（未因归属未知把全线判满）`);
const lift = await post('/api/manual-lift', { slot: 1, line: 'loop', boot: 'u2', holder: '王班', at: 12 });
out(`  捞取结果：${lift.result.notice.message}`);
loopCap = await (await fetch(`${api.baseUrl}/api/capacity?line=loop&at=12`)).json();
out(`  清格后 loop 负载 ${loopCap.line.occupiedSlots}/${loopCap.line.capacitySlots}，未明格数=${loopCap.line.cellUnits.filter(c => c.unknown).length}`);

// 另一处终端（对等资料终端）接收 cell-cleared submit
const peerPackets = [];
const peer = openStation({}, packet => peerPackets.push(packet));
const peerEndpoint = await listen(peer);
const gateway = new DeviceGateway({ stations: [] });
await gateway.publishNoticeToPeers(lift.result.notice, [{ name: 'merge-R-peer', ...peerEndpoint }]);
out(`  另一处终端收到联动指令：${JSON.stringify(peerPackets[0]?.data?.kind ?? peerPackets)}`);
const hardChecks = [
  { name: '未明格占实际负载且线仍可进', ok: loopCap.line.occupiedSlots === 0 && loopCap.line.capacitySlots === 3 },
  { name: '清格通知精确指出原未明格（loop 第1格 boot=u2）', ok: lift.result.notice.clearedPart.includes('回流线') && lift.result.notice.clearedPart.includes('第 1 格') && lift.result.notice.clearedPart.includes('u2') },
  { name: '已登记新一轮交接 round 且实物由王班保管', ok: lift.result.round.status === 'open' && lift.result.parcel.custodian?.holder === '王班' && lift.result.parcel.status === 'manual-held' },
  { name: '另一处终端收到 cell-cleared 资料', ok: peerPackets[0]?.data?.kind === 'cell-cleared' && peerPackets[0]?.data?.cell?.boot === 'u2' },
];
totals.push({ branch: 'unknown-cell-clear', ...printChecks(hardChecks) });

// 6) 跨班 + 换笼车拒许
section('硬规则：原班已取得窗口受领确认，接替班不能凭换笼车重新许诺独立件');
await post('/api/events', { stream: 'cages', record: { id: 'C2B', accepts: ['Q1', 'Q2'], capacity: 2 } });
await post('/api/events', { stream: 'dockSlots', record: { id: 'dock-east', cages: ['C2', 'C2B'], span: [11, 14], uses: 1, shift: 'peak' } });
await post('/api/reservations', { orderId: 'Q2', dockId: 'dock-east', cageId: 'C2', at: 12, shift: 'peak', by: 'peak-desk' });
await post('/api/shift-change', { fromShift: 'peak', toShift: 'late', at: 14, by: 'late-desk' });
let swapErr = null, occupyErr = null, fallbackErr = null;
try { await post('/api/reservations', { orderId: 'Q2', dockId: 'dock-east', cageId: 'C2B', at: 13, shift: 'late', by: 'late-desk' }); }
catch (e) { swapErr = e; }
try { await post('/api/reservations', { orderId: 'Q1', dockId: 'dock-east', cageId: 'C2', at: 13, shift: 'late', by: 'late-desk' }); }
catch (e) { occupyErr = e; }
await post('/api/events', { stream: 'replay-after', record: { id: 'demo-q2-miss', kind: 'missed-window', order: 'Q2', at: 14 } });
try { await post('/api/fallback/accept', { orderId: 'Q2', dockId: 'dock-west', at: 15, by: 'late-desk' }); }
catch (e) { fallbackErr = e; }
snap = await (await fetch(`${api.baseUrl}/api/state`)).json();
const eastAccs = snap.acceptances.filter(a => a.dockId === 'dock-east');
const shiftChecks = [
  { name: '换笼车 C2→C2B 重新许诺被拒（ACCEPTANCE_BOUND_ACROSS_SHIFTS）', ok: swapErr?.code === 'ACCEPTANCE_BOUND_ACROSS_SHIFTS', detail: swapErr?.code },
  { name: '接替班把东点改许 Q1 被拒（DOCK_WINDOW_OCCUPIED）', ok: occupyErr?.code === 'DOCK_WINDOW_OCCUPIED', detail: occupyErr?.code },
  { name: 'Q2 原窗已过且不允许迟交，补班接受被拒（FALLBACK_NOT_ALLOWED）', ok: fallbackErr?.code === 'FALLBACK_NOT_ALLOWED', detail: fallbackErr?.code },
  { name: '东点仍只有原班 Q2/C2 一条占用，未产生第二个许诺', ok: eastAccs.length === 1 && eastAccs[0].orderId === 'Q2' && eastAccs[0].cageId === 'C2' && eastAccs[0].shift === 'peak', detail: eastAccs },
];
totals.push({ branch: 'cross-shift', ...printChecks(shiftChecks) });

// 汇总
section('汇总');
let allPass = true;
for (const t of totals) {
  out(`  ${t.pass === t.total ? '✅' : '❌'} ${t.branch}: ${t.pass}/${t.total}`);
  if (t.pass !== t.total) allPass = false;
}
out('');
out(allPass ? '🎉 全部场景断言通过。值班控制台：' + api.baseUrl + '/' : '⚠️ 存在未通过断言，见上。');

station.close();
peer.close();
await service.close();
process.exit(allPass ? 0 : 1);
