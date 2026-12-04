import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import net from 'node:net';
import test from 'node:test';
import { openStation } from '../tools/station.mjs';
import { StationClient } from '../src/protocol.mjs';
import { DeviceGateway, MemoryCheckpoint } from '../src/gateway.mjs';
import { createOrderService } from '../src/http-server.mjs';
import { SortingOrderEngine } from '../src/engine.mjs';
import { splitChannels } from '../src/fixture-select.mjs';

const fixture = fileURLToPath(new URL('../inputs.json', import.meta.url));
const input = JSON.parse(await readFile(fixture, 'utf8'));

function listen(server, port = 0, host = '127.0.0.1') {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => resolve({ host, port: server.address().port }));
  });
}

async function freePort() {
  const s = net.createServer();
  await new Promise((resolve, reject) => { s.once('error', reject); s.listen(0, '127.0.0.1', resolve); });
  const { port } = s.address();
  await new Promise(r => s.close(r));
  return port;
}

test('资料协议客户端：分页游标、重复读页、submit 回执与终端收包', { timeout: 8000 }, async () => {
  const packets = [];
  const station = openStation(input, packet => packets.push(packet));
  const ep = await listen(station);
  try {
    const client = new StationClient(ep);
    await client.connect();
    const first = await client.readPage('sorter', 0, 1);
    assert.deepEqual(first, { kind: 'page', stream: 'sorter', next: 1, end: false, records: [input.sorter[0]] });
    // 同一游标重复读返回同一页（读取不推进游标）
    assert.deepEqual(await client.readPage('sorter', 0, 1), first);
    const rest = await client.readPage('sorter', 1, 100);
    assert.equal(rest.end, true);
    assert.deepEqual(rest.records, input.sorter.slice(1));
    const all = await client.readAll('allocatorFacts');
    assert.equal(all.length, 6);
    const receipt = await client.submit('gw-1', { kind: 'observe', note: 'x' });
    assert.deepEqual(receipt, { kind: 'receipt', id: 'gw-1' });
    assert.deepEqual(packets[0], { id: 'gw-1', data: { kind: 'observe', note: 'x' } });
    client.close();
  } finally {
    await new Promise(r => station.close(r));
  }
});

test('网关连接三个拆分终端（读头/分拣线/班组）并经 HTTP 汇入办理服务', { timeout: 15000 }, async () => {
  const channels = splitChannels(input);
  const servers = [];
  const endpoints = {};
  for (const [name, data] of Object.entries(channels)) {
    const server = openStation(data, () => {});
    servers.push(server);
    endpoints[name] = await listen(server);
  }
  const service = createOrderService();
  const api = await service.listen(0, '127.0.0.1');
  const gateway = new DeviceGateway({
    stations: [
      { name: 'readheads', channel: 'readheads', ...endpoints.readheads, streams: Object.keys(channels.readheads) },
      { name: 'line', channel: 'line', ...endpoints.line, streams: Object.keys(channels.line) },
      { name: 'team', channel: 'team', ...endpoints.team, streams: Object.keys(channels.team) },
    ],
    apiUrl: api.baseUrl,
    checkpoint: new MemoryCheckpoint(),
    reconnectMs: 50,
  });
  try {
    await gateway.start();
    await gateway.whenCaughtUp(5000);
    assert.equal(gateway.stats.records, 33, `实际转发 ${gateway.stats.records}`);
    assert.equal(gateway.stats.pages >= 11, true);
    assert.equal(gateway.stats.cursors['readheads:sorter'], 5);
    assert.equal(gateway.stats.cursors['team:allocatorFacts'], 6);

    const state = await (await fetch(`${api.baseUrl}/api/state`)).json();
    assert.equal(state.counts.ingestErrors, 0, JSON.stringify(state.ingestErrors));
    // 三通道数据在同一办理状态中汇合
    assert.ok(state.orders.some(o => o.id === 'Q1' && o.mustGroup));
    assert.ok(state.orders.some(o => o.id === 'Q2'));
    assert.equal(state.lines.map(l => l.lineId).sort().join(','), 'aux,loop,main');
    assert.equal(state.docks.map(d => d.dockId).sort().join(','), 'dock-east,dock-west');
    assert.ok(state.facts.readyTogether.some(f => f.order === 'Q1'));
    assert.equal(state.custody.find(c => c.parcelId === 'P1')?.holder, 'lead');
    // 读头通道的乱序脉冲也已入账
    assert.ok(state.eventLog.some(e => e.id === 'g5' && e.stream === 'sorter'));
    assert.ok(state.eventLog.some(e => e.id === 'g4' && e.stream === 'sorter'));

    // HTTP 侧 stream#id 幂等：重放一条已入账资料不增加事件数
    const before = state.counts.events;
    const r = await fetch(`${api.baseUrl}/api/events`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ stream: 'sorter', record: input.sorter[0] }),
    });
    const j = await r.json();
    assert.equal(j.results[0].duplicate, true);
    const state2 = await (await fetch(`${api.baseUrl}/api/state`)).json();
    assert.equal(state2.counts.events, before);
    await gateway.stop();
    await service.close();
  } finally {
    for (const s of servers) await new Promise(r => s.close(r));
  }
});

test('网关遇连接拒绝后按检查点重连，恢复后资料入账且去重', { timeout: 15000 }, async () => {
  const port = await freePort();
  const engine = new SortingOrderEngine();
  const gateway = new DeviceGateway({
    stations: [{ name: 'flaky', channel: 'readheads', host: '127.0.0.1', port, streams: ['sorter'] }],
    engine,
    checkpoint: new MemoryCheckpoint(),
    reconnectMs: 30,
  });
  const started = gateway.start(); // 后台运行（先连不上）
  await new Promise(r => setTimeout(r, 120));
  assert.ok(gateway.stats.errors >= 1);
  assert.match(gateway.stats.stationState.flaky ?? '', /^error:/);

  // 同一端口拉起合成终端
  const station = openStation({ sorter: input.sorter }, () => {});
  await listen(station, port);
  try {
    await Promise.race([
      started,
      new Promise((_, reject) => setTimeout(() => reject(new Error('网关重连后未完成')), 8000)),
    ]);
    await gateway.whenCaughtUp(3000);
    assert.equal(engine.state.signalLog.length, 5);
    assert.equal(gateway.stats.cursors['flaky:sorter'], 5);
    // 再跑一次回填（模拟重连续读）：游标在末尾，无新增
    await gateway.stop();
    assert.equal(engine.state.events.filter(e => e.stream === 'sorter').length, 5);
  } finally {
    await new Promise(r => station.close(r));
  }
});
