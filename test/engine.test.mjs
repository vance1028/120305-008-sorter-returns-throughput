import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { SortingOrderEngine } from '../src/engine.mjs';
import { analyzeDecision } from '../src/allocator.mjs';
import { inHalfOpen, DomainError } from '../src/domain.mjs';
import { preDecisionEvents } from '../src/fixture-select.mjs';

const fixture = fileURLToPath(new URL('../inputs.json', import.meta.url));
const input = JSON.parse(await readFile(fixture, 'utf8'));

function seedDecisionWorld(engine = new SortingOrderEngine()) {
  for (const { stream, record } of preDecisionEvents(input, 11)) {
    engine.applyRaw(record, { stream });
  }
  return engine;
}

function feedStreamRaw(engine, stream) {
  for (const record of input[stream] ?? []) engine.applyRaw(record, { stream });
}

test('半开时窗：终点时刻即窗外（ga3@14 构成 missed）', () => {
  assert.equal(inHalfOpen([11, 14], 13), true);
  assert.equal(inHalfOpen([11, 14], 11), true);
  assert.equal(inHalfOpen([11, 14], 14), false);
  assert.equal(inHalfOpen([16, 18], 17), true);
});

test('决策前切片：en4/en5@11 已入、d2@13 被排除，30 条资料无归约错误', () => {
  const engine = seedDecisionWorld();
  const snap = engine.snapshot();
  assert.equal(snap.counts.ingestErrors, 0, JSON.stringify(snap.ingestErrors));
  assert.equal(engine.state.handovers.has('d2'), false);
  assert.equal(engine.state.orders.has('Q1'), true);
  assert.equal(engine.state.facts.readyTogether.some(f => f.order === 'Q1'), true);
  // P1 由 lead 保管（a2），P3 由 aux-lead 持有（a4）
  assert.equal(engine.parcelView('P1').custodian.holder, 'lead');
  assert.equal(engine.parcelView('P3').custodian.holder, 'aux-lead');
});

test('t=11 决策分析给出两个可行取舍，并指出保留东点期间 Q2 无合规去处', () => {
  const engine = seedDecisionWorld();
  const d = analyzeDecision(engine, 11);
  assert.equal(d.recommendation, 'reserve-east-for-group-Q1');
  const byId = Object.fromEntries(d.resolutions.map(r => [r.id, r]));
  assert.equal(byId['reserve-east-for-group-Q1'].feasible, true);
  assert.equal(byId['reserve-east-for-independent-Q2'].feasible, true);
  const indep = byId['reserve-east-for-group-Q1'].independentDuringReservation;
  assert.deepEqual(indep.compliantDestinations, []);
  assert.match(indep.answer, /没有合规的交接去处/);
  // 东点当前开放且空闲；西点在 11 点尚未开放（未来补班）
  const east = d.docks.find(x => x.dockId === 'dock-east');
  const west = d.docks.find(x => x.dockId === 'dock-west');
  assert.equal(east.spanOpenAtDecision, true);
  assert.equal(east.freePosition, true);
  assert.equal(west.spanOpenAtDecision, false);
});

test('读头重复脉冲、闸门应答、满格都不产生完成或费用；d2 只计 P1', () => {
  const engine = new SortingOrderEngine();
  for (const s of ['lines', 'orders', 'cages', 'dockSlots', 'commitments', 'entry']) feedStreamRaw(engine, s);
  // 按数组到达顺序喂全部读头资料（含乱序 g5 在 g4 之后）
  feedStreamRaw(engine, 'sorter');
  feedStreamRaw(engine, 'chutes'); // d1 full + d2 docked [P1]
  feedStreamRaw(engine, 'manual');
  const q1 = engine.orderView('Q1');
  assert.equal(q1.deliveredCount, 1);
  assert.deepEqual(q1.delivered.map(d => d.parcelId), ['P1']);
  assert.deepEqual(q1.missing, ['P2']);
  assert.equal(q1.settlement.chargeablePieces, 1);
  assert.equal(q1.settlement.valid[0].handoverId, 'd2');
  // g1/g5 同格同 boot 两次 passed 只形成一个格单元、P1 不重复计件
  const mainA = engine.state.slotCells.get('main#2#a');
  assert.equal(mainA.pulseCount, 2);
  assert.equal(mainA.evidenceIds.map(String).sort().join(','), 'g1,g5');
  const p1 = engine.parcelView('P1');
  const passedForP1 = p1.pulses.filter(p => p.kind === 'passed');
  assert.ok(passedForP1.length >= 2);
  // 闸门应答与满格事件留痕但不是交接
  assert.equal(engine.state.routeAcks.some(a => a.id === 'g2' && a.route === 'C1'), true);
  assert.equal(engine.state.chuteEvents.some(e => e.id === 'd1' && e.kind === 'full'), true);
  assert.equal(engine.state.handovers.size, 1);
});

test('乱序补来的旧脉冲 g5 保留证据但不复活已清除负载', () => {
  const engine = new SortingOrderEngine();
  for (const s of ['lines', 'orders', 'cages', 'dockSlots', 'commitments', 'entry']) feedStreamRaw(engine, s);
  feedStreamRaw(engine, 'sorter'); // 数组顺序：g1 g2 g3 g4 g5
  const cell = engine.state.slotCells.get('main#2#a');
  // g3 的回流处理已把 main#2#a 清除；g5 晚到只追加 late 证据
  assert.equal(cell.status, 'cleared');
  assert.ok(cell.lateEvidenceIds.includes('g5'));
  assert.equal(cell.pulseCount, 2);
  const g5 = engine.parcelView('P1').pulses.find(p => p.eventId === 'g5');
  assert.equal(g5.late, true);
  assert.equal(g5.attributed, true);
  // 当前线体负载不因旧脉冲虚增
  const main = engine.lineAvailability('main', 11);
  assert.equal(main.cellUnits.some(c => c.key === 'main#2#a' && c.status === 'occupied'), false);
});

test('归属未明回流格占实际负载但线不判满；人工捞取登记新一轮交接并发清格通知', () => {
  const notices = [];
  const engine = seedDecisionWorld(new SortingOrderEngine({ onNotice: n => notices.push(n) }));
  engine.applyRaw({ id: 'u-pulse-1', kind: 'passed', unit: 'loop', boot: 'u2', slot: 1, at: 12 }, { stream: 'sorter' });
  const before = engine.lineAvailability('loop', 12);
  assert.equal(before.capacitySlots, 3);
  assert.equal(before.occupiedSlots, 1);
  assert.equal(before.freeSlots, 2);
  assert.equal(before.canEnter, true);
  assert.equal(before.cellUnits[0].unknown, true);

  const result = engine.registerManualLift({ slot: 1, line: 'loop', boot: 'u2', holder: '王班', at: 12 });
  assert.match(result.notice.clearedPart, /回流线第 1 格（循环 boot=u2）/);
  assert.equal(result.round.status, 'open');
  assert.equal(result.parcel.status, 'manual-held');
  assert.equal(result.parcel.custodian.holder, '王班');
  const u2Notices = notices.filter(n => n.cell?.boot === 'u2');
  assert.equal(u2Notices.length, 1);
  assert.equal(u2Notices[0].kind, 'cell-cleared');
  assert.equal(u2Notices[0].lineLoadAfter.occupiedSlots, 0);
  const after = engine.lineAvailability('loop', 12);
  assert.equal(after.occupiedSlots, 0);
  assert.equal(after.canEnter, true);
  // 种子中的 m1（P1 回流格）也产生过一条清格通知，通知板共 2 条
  assert.equal(engine.state.notices.length, 2);
  // 新一轮交接：班组把捞起的实物绑定到新工单，并在临时处理点笼车完成交接
  const pid = result.parcel.id;
  engine.applyRaw({ id: 'Q8', mustGroup: false, parcels: [pid], window: [0, 100], qty: 1 }, { stream: 'orders' });
  engine.applyRaw({ id: 'C9', accepts: ['Q8'], capacity: 1 }, { stream: 'cages' });
  const h = engine.registerHandover({ orderId: 'Q8', cageId: 'C9', idIn: [pid], at: 13 });
  assert.equal(h.parcels[0], pid);
  assert.equal(h.conflicts.length, 0);
  assert.equal(engine.parcelView(pid).status, 'handed');
  assert.equal(engine.orderView('Q8').settlement.chargeablePieces, 1);
});

test('线体可进与笼车可收是两套状态；Q3@16 main 线可进但无合规交接', () => {
  const engine = seedDecisionWorld();
  // 分支 B 结局：Q1 已占西点
  for (const rec of [
    { id: 'gb1', kind: 'accepted-slot', order: 'Q2', dock: 'dock-east', at: 12, shift: 'peak' },
    { id: 'gb2', kind: 'docked', order: 'Q2', dock: 'dock-east', cage: 'C2', idIn: ['P3'], at: 13, shift: 'peak' },
    { id: 'gb3', kind: 'fallback-accepted', order: 'Q1', dock: 'dock-west', at: 14 },
  ]) engine.applyRaw(rec, { stream: 'replay-after' });
  const avail = engine.intakeAvailability({ orderId: 'Q3', line: 'main', at: 16 });
  assert.equal(avail.line.canEnter, true);
  assert.equal(avail.hasCompliantHandover, false);
  assert.equal(avail.verdict.feedLine, 'go');
  assert.equal(avail.verdict.handover, 'none-compliant');
  const west = avail.docks.find(d => d.dockId === 'dock-west');
  assert.equal(west.spanOpen, true);
  assert.ok(west.blockers.some(b => b.code === 'DOCK_WINDOW_OCCUPIED' || b.code === 'NO_COMPATIBLE_CAGE'));
});

test('一窗一单：Q1 占东点后 Q2 再保留被拒；跨班换笼车被拒且原占用不变', () => {
  const engine = seedDecisionWorld();
  engine.reserveSlot({ orderId: 'Q1', dockId: 'dock-east', at: 11, shift: 'peak', by: 'peak-desk' });
  engine.changeShift({ toShift: 'late', at: 14 });
  assert.throws(() => engine.reserveSlot({ orderId: 'Q2', dockId: 'dock-east', at: 13, shift: 'late' }),
    err => err instanceof DomainError && err.code === 'DOCK_WINDOW_OCCUPIED');
  // 引入一个“换出来的笼车” C2B 并挂到东点
  engine.applyRaw({ id: 'C2B', accepts: ['Q1', 'Q2'], capacity: 2 }, { stream: 'cages' });
  engine.applyRaw({ id: 'dock-east', cages: ['C2', 'C2B'], span: [11, 14], uses: 1, shift: 'peak' }, { stream: 'dockSlots' });
  // 先让原班 Q2 取得确认（另起世界更清晰，这里直接验证 Q1 占用下换笼车同样被配额拦截）
  assert.throws(() => engine.reserveSlot({ orderId: 'Q2', dockId: 'dock-east', cageId: 'C2B', at: 13, shift: 'late' }),
    err => err.code === 'DOCK_WINDOW_OCCUPIED');

  // 同一订单原班已确认、接替班换笼车 → ACCEPTANCE_BOUND_ACROSS_SHIFTS
  const engine2 = seedDecisionWorld();
  engine2.applyRaw({ id: 'C2B', accepts: ['Q1', 'Q2'], capacity: 2 }, { stream: 'cages' });
  engine2.applyRaw({ id: 'dock-east', cages: ['C2', 'C2B'], span: [11, 14], uses: 1, shift: 'peak' }, { stream: 'dockSlots' });
  engine2.reserveSlot({ orderId: 'Q2', dockId: 'dock-east', cageId: 'C2', at: 12, shift: 'peak' });
  engine2.changeShift({ fromShift: 'peak', toShift: 'late', at: 14 });
  assert.throws(() => engine2.reserveSlot({ orderId: 'Q2', dockId: 'dock-east', cageId: 'C2B', at: 13, shift: 'late' }),
    err => err.code === 'ACCEPTANCE_BOUND_ACROSS_SHIFTS');
  const eastAccs = [...engine2.state.acceptances.values()].filter(a => a.dockId === 'dock-east');
  assert.equal(eastAccs.length, 1);
  assert.equal(eastAccs[0].cageId, 'C2');
  assert.equal(eastAccs[0].shift, 'peak');
});

test('Q2 不允许迟交：错过原窗后客户改约被拒；Q1 改约需客户确认且原承诺留史', () => {
  const engine = seedDecisionWorld();
  engine.markWindowMissed({ orderId: 'Q2', at: 14 });
  assert.throws(() => engine.acceptFallback({ orderId: 'Q2', dockId: 'dock-west', at: 15 }),
    err => err.code === 'FALLBACK_NOT_ALLOWED');

  // a5 只是提议
  const offer = engine.offerFallback({ orderId: 'Q1', dockId: 'dock-west', at: 11 });
  assert.equal(offer.status, 'proposed');
  assert.equal(engine.state.acceptances.size, 0);
  // 客户确认 gb3 才成立
  const r = engine.acceptFallback({ orderId: 'Q1', dockId: 'dock-west', at: 14, evidenceId: 'gb3' });
  assert.equal(r.amendment.kind, 'fallback');
  assert.equal(r.amendment.status, 'active');
  const q1 = engine.orderView('Q1');
  assert.equal(q1.arrangements.length, 2);
  const primary = q1.arrangements.find(a => a.kind === 'primary');
  assert.equal(primary.status, 'superseded');
  assert.equal(primary.supersededBy, 'arr-gb3');
  // 西点占用存在且绑定 C3/late
  const westAcc = [...engine.state.acceptances.values()].find(a => a.dockId === 'dock-west');
  assert.equal(westAcc.cageId, 'C3');
  assert.equal(westAcc.shift, 'late');
  // gb4 成组交接后完成
  engine.applyRaw({ id: 'gb4', kind: 'docked', order: 'Q1', dock: 'dock-west', cage: 'C3', idIn: ['P1', 'P2'], at: 17, shift: 'late' }, { stream: 'replay-after' });
  const done = engine.orderView('Q1');
  assert.equal(done.status, 'completed');
  assert.equal(done.settlement.chargeablePieces, 2);
  assert.equal(done.groupHandover.id, 'gb4');
});

test('事件资料按 stream#id 幂等去重；定义资料同 id 修订为 upsert', () => {
  const engine = seedDecisionWorld();
  const eventCountBefore = engine.state.events.filter(e => !['lines', 'orders', 'cages', 'dockSlots', 'commitments'].includes(e.stream)).length;
  // 重放决策前切片中的事件流（entry/sorter/chutes/manual/allocatorFacts）
  const eventItems = preDecisionEvents(input, 11).filter(({ stream }) =>
    ['entry', 'sorter', 'chutes', 'manual', 'allocatorFacts'].includes(stream));
  for (const { stream, record } of eventItems) engine.applyRaw(record, { stream });
  const eventCountAfter = engine.state.events.filter(e => !['lines', 'orders', 'cages', 'dockSlots', 'commitments'].includes(e.stream)).length;
  assert.equal(eventCountAfter, eventCountBefore);
  assert.equal(engine.state.handovers.size, 0); // d2 不在切片
  // 定义同 id 修订生效且不产生重复实体
  engine.applyRaw({ id: 'dock-east', cages: ['C2'], span: [11, 14], uses: 1, shift: 'peak' }, { stream: 'dockSlots' });
  assert.equal(engine.state.docks.size, 2);
  assert.deepEqual(engine.state.docks.get('dock-east').cages, ['C2']);
});

test('值班员可以用新订单开始办理（API 同款引擎方法路径）', () => {
  const engine = new SortingOrderEngine();
  engine.applyRaw({ id: 'Q9', mustGroup: false, parcels: ['PX'], window: [0, 100], qty: 1 }, { stream: 'orders' });
  const q9 = engine.orderView('Q9');
  assert.equal(q9.status, 'new');
  engine.applyRaw({ id: 'en9', kind: 'placed', parcel: 'PX', line: 'aux', at: 1 }, { stream: 'entry' });
  assert.equal(engine.parcelView('PX').status, 'on-line');
  engine.applyRaw({ id: 'hd9', kind: 'docked', order: 'Q9', cage: 'C1', idIn: ['PX'], at: 5 }, { stream: 'chutes' });
  assert.equal(engine.orderView('Q9').status, 'completed');
});
