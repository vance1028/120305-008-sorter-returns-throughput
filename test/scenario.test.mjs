import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { openStation } from '../tools/station.mjs';
import { createOrderService } from '../src/http-server.mjs';
import { runProtocolBranch, evaluateHistoryReconcile } from '../src/scenario-runner.mjs';
import { DEFINITION_STREAMS, historyPartialHandover, REPLAY_IDS } from '../src/fixture-select.mjs';

const repoRoot = fileURLToPath(new URL('..', import.meta.url));
const fixture = new URL('../inputs.json', import.meta.url);
const fixturePath = fileURLToPath(fixture);
const input = JSON.parse(await readFile(fixturePath, 'utf8'));

function listen(server, port = 0, host = '127.0.0.1') {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => resolve({ host, port: server.address().port }));
  });
}

async function postJson(baseUrl, path, body) {
  const res = await fetch(`${baseUrl}${path}`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  });
  return { status: res.status, json: await res.json() };
}

test('端到端：group-in-east 分支（成组单占东点，Q2 逾期退款，Q3 查容量）', { timeout: 20000 }, async t => {
  const station = openStation(input, () => {});
  const endpoint = await listen(station);
  const service = createOrderService();
  const api = await service.listen(0, '127.0.0.1');
  t.after(async () => { await service.close(); await new Promise(r => station.close(r)); });

  const result = await runProtocolBranch({ endpoint, apiBase: api.baseUrl, branchId: REPLAY_IDS.GROUP_EAST });
  const failed = result.checks.filter(c => !c.ok);
  assert.equal(failed.length, 0, failed.map(c => `${c.name} => ${c.detail}`).join('\n'));
  assert.ok(result.decision.resolutions.length === 2);
  // 决策前容量：三条线槽位均可进（种子状态已完成入线/回流/人工取出的真实迁移）
  assert.equal(result.capacityAt11.main.line.canEnter, true);
  assert.equal(result.capacityAt11.loop.line.canEnter, true);
  assert.equal(result.capacityAt11.aux.line.canEnter, true);
});

test('端到端：independent-in-east 分支（Q2 东点完成，Q1 客户确认西点改约并成组交接，gb5 先于 gb4）', { timeout: 20000 }, async t => {
  const station = openStation(input, () => {});
  const endpoint = await listen(station);
  const service = createOrderService();
  const api = await service.listen(0, '127.0.0.1');
  t.after(async () => { await service.close(); await new Promise(r => station.close(r)); });

  await postJson(api.baseUrl, '/api/reset', {});
  const result = await runProtocolBranch({ endpoint, apiBase: api.baseUrl, branchId: REPLAY_IDS.INDEPENDENT_EAST });
  const failed = result.checks.filter(c => !c.ok);
  assert.equal(failed.length, 0, failed.map(c => `${c.name} => ${c.detail}`).join('\n'));

  // 值班控制台页面可访问，且内联脚本语法可编译（防止对象键等笔误让整页失效）
  const page = await fetch(`${api.baseUrl}/`);
  assert.equal(page.status, 200);
  const html = await page.text();
  assert.match(html, /跨境分拣峰时办理台/);
  const inline = html.match(/<script>([\s\S]*?)<\/script>/)?.[1] ?? '';
  assert.ok(inline.length > 1000);
  assert.doesNotThrow(() => new Function(inline), '控制台内联脚本存在语法错误');
});

test('d2 原历史单独核对：部分实交 1/2，且不与 replay 混用', { timeout: 10000 }, async t => {
  const service = createOrderService();
  const api = await service.listen(0, '127.0.0.1');
  t.after(() => service.close());
  for (const stream of DEFINITION_STREAMS) {
    for (const record of input[stream] ?? []) {
      const r = await postJson(api.baseUrl, '/api/events', { stream, record });
      assert.equal(r.status, 200);
    }
  }
  const d2 = historyPartialHandover(input);
  assert.ok(d2 && d2.id === 'd2');
  await postJson(api.baseUrl, '/api/events', { stream: 'chutes', record: d2 });
  const snap = await (await fetch(`${api.baseUrl}/api/state`)).json();
  const checks = evaluateHistoryReconcile(snap);
  const failed = checks.filter(c => !c.ok);
  assert.equal(failed.length, 0, failed.map(c => c.name).join('; '));
  // 该世界里没有任何 replay 事件
  assert.equal(snap.acceptances.length, 0);
  assert.equal(snap.handovers.length, 1);
});

test('值班员通过 HTTP 以新订单开始：新读头包号、同格跨循环重用、成组暂存与笼车交接', { timeout: 10000 }, async t => {
  const service = createOrderService();
  const api = await service.listen(0, '127.0.0.1');
  t.after(() => service.close());
  const ev = (stream, record) => postJson(api.baseUrl, '/api/events', { stream, record });

  await ev('lines', { id: 'main', merge: 'R', slots: 3 });
  const created = await postJson(api.baseUrl, '/api/orders', {
    id: 'Q10', mustGroup: true, parcels: ['A1', 'A2'], window: [0, 100], qty: 2,
  });
  assert.equal(created.status, 201);

  // 真实入线：A1 已放置，A2 仍在主线入口等位
  await ev('entry', { id: 'e10', kind: 'placed', parcel: 'A1', line: 'main', at: 1 });
  await ev('entry', { id: 'e11', kind: 'waiting', parcel: 'A2', line: 'main', at: 2 });
  let state = await (await fetch(`${api.baseUrl}/api/state`)).json();
  const stageA2 = state.staging.find(g => g.orderId === 'Q10' && g.parcelId === 'A2');
  assert.ok(stageA2 && stageA2.reason === 'group-not-complete-pieces-staged', JSON.stringify(state.staging));

  // 新读头读到实际包号 A1（boot c1 格1）；旧光电脉冲在另一 boot 循环重用同一格序（boot c2 格1）
  await ev('sorter', { id: 'r10', kind: 'read', unit: 'main', boot: 'c1', slot: 1, at: 3, parcel: 'A1' });
  await ev('sorter', { id: 'r11', kind: 'passed', unit: 'main', boot: 'c2', slot: 1, at: 4 });
  const cap = await (await fetch(`${api.baseUrl}/api/capacity?line=main&at=5`)).json();
  assert.equal(cap.line.occupiedSlots, 2);
  assert.equal(cap.line.freeSlots, 1);
  assert.equal(cap.line.canEnter, true);
  assert.deepEqual(cap.line.cellUnits.map(c => c.key).sort(), ['main#1#c1', 'main#1#c2']);
  assert.equal(cap.line.cellUnits.find(c => c.key === 'main#1#c2').parcelId, 'A2');

  // 两件到达交接准备位后输送槽位释放（ready-for-dock 不是交接）
  await ev('entry', { id: 'e12', kind: 'ready-for-dock', parcel: 'A1', line: 'main', at: 6 });
  await ev('entry', { id: 'e13', kind: 'ready-for-dock', parcel: 'A2', line: 'main', at: 6 });
  const cap2 = await (await fetch(`${api.baseUrl}/api/capacity?line=main&at=6`)).json();
  assert.equal(cap2.line.occupiedSlots, 0);

  // 临时处理点笼车受理该成组单，一次交接两件
  await ev('cages', { id: 'C10', accepts: ['Q10'], capacity: 2 });
  const hd = await postJson(api.baseUrl, '/api/handovers', {
    orderId: 'Q10', cageId: 'C10', idIn: ['A1', 'A2'], at: 7, shift: 'peak',
  });
  assert.equal(hd.status, 201, JSON.stringify(hd.json));
  const q10 = await (await fetch(`${api.baseUrl}/api/orders/Q10`)).json();
  assert.equal(q10.status, 'completed');
  assert.equal(q10.groupHandover.parcels.join(','), 'A1,A2');
  assert.equal(q10.settlement.chargeablePieces, 2);
  assert.equal(q10.handovers.length, 1); // 读头/脉冲再多也不增记交接次数
});

test('order-service CLI 以 --seed 启动并输出端口 JSON，API 可查决策现场', { timeout: 15000 }, async t => {
  const child = spawn(process.execPath, [fileURLToPath(new URL('../src/order-service.mjs', import.meta.url)), '--port', '0', '--seed', fixturePath], {
    cwd: repoRoot, stdio: ['ignore', 'pipe', 'inherit'],
  });
  const exited = once(child, 'exit');
  t.after(async () => { child.kill(); await exited; });
  const logs = createInterface({ input: child.stdout });
  const first = await Promise.race([once(logs, 'line'), exited.then(() => { throw new Error('服务 CLI 无法启动'); })]);
  const info = JSON.parse(first[0]);
  assert.ok(Number.isInteger(info.port) && info.port > 0);
  const health = await (await fetch(`http://127.0.0.1:${info.port}/api/health`)).json();
  assert.equal(health.ok, true);
  const state = await (await fetch(`http://127.0.0.1:${info.port}/api/state`)).json();
  assert.equal(state.counts.ingestErrors, 0);
  assert.ok(state.orders.some(o => o.id === 'Q1'));
  assert.equal(state.handovers.length, 0, '种子切片不含 d2@13');
});
