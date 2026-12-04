// 场景回放运行器：通过资料协议 TCP 从合成终端读取现场资料，
// 按 README 规定的检查次序驱动分拣单办理服务（HTTP API），并给出共享断言结果。
// demo 与 test/scenario.test.mjs 共用本模块，保证“演示即验收”。
import { StationClient } from './protocol.mjs';
import { preDecisionEvents, replayAfter } from './fixture-select.mjs';
import { REPLAY_IDS } from './fixture-select.mjs';

const PROTOCOL_STREAMS = [
  'lines', 'sorter', 'orders', 'chutes', 'manual', 'entry',
  'cages', 'commitments', 'dockSlots', 'allocatorFacts', 'replays',
];

/** 经协议把整份现场资料从终端读出来（每流分页，游标从 0）。 */
export async function readInputOverProtocol(endpoint) {
  const client = new StationClient(endpoint, { timeoutMs: 5000 });
  await client.connect();
  try {
    const wire = {};
    for (const stream of PROTOCOL_STREAMS) {
      wire[stream] = await client.readAll(stream, { cursor: 0, size: 100 });
    }
    return wire;
  } finally {
    client.close();
  }
}

async function apiCall(baseUrl, path, options = {}) {
  const res = await fetch(`${baseUrl.replace(/\/$/, '')}${path}`, {
    headers: { 'content-type': 'application/json' },
    ...options,
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  const json = await res.json().catch(() => ({ error: `非 JSON 响应 ${res.status}` }));
  if (!res.ok) {
    const err = new Error(json.error ?? `API ${res.status}`);
    err.status = res.status;
    err.code = json.code;
    err.details = json.details;
    err.body = json;
    throw err;
  }
  return json;
}

/**
 * 跑一个完整分支：协议读资料 → 喂决策前切片 → 取 t=11 决策与容量 →
 * 严格按数组顺序追加该 replay 的 after → 取最终快照并评估预期。
 */
export async function runProtocolBranch({ endpoint, apiBase, branchId, decisionAt = 11 }) {
  const wireInput = await readInputOverProtocol(endpoint);
  const seed = preDecisionEvents(wireInput, decisionAt);

  const seedResults = [];
  for (const item of seed) {
    seedResults.push(await apiCall(apiBase, '/api/events', {
      method: 'POST',
      body: { stream: item.stream, record: item.record },
    }));
  }

  const decision = await apiCall(apiBase, `/api/decision?at=${decisionAt}`);
  const capacityAt11 = {};
  for (const line of ['main', 'loop', 'aux']) {
    capacityAt11[line] = await apiCall(apiBase, `/api/capacity?line=${line}&at=${decisionAt}`);
  }

  const followUps = replayAfter(wireInput, branchId);
  const followResults = [];
  for (const item of followUps) {
    followResults.push(await apiCall(apiBase, '/api/events', {
      method: 'POST',
      body: { stream: item.stream, record: item.record },
    }));
  }

  const snapshot = await apiCall(apiBase, '/api/state');
  const checks = evaluateBranch(snapshot, branchId);
  return { branchId, wireInput, seedCount: seed.length, decision, capacityAt11, snapshot, checks, allPassed: checks.every(c => c.ok) };
}

function findOrder(snapshot, id) {
  return snapshot.orders.find(o => o.id === id) ?? null;
}
function findReq(snapshot, id) {
  return snapshot.entryRequests.find(r => r.id === id) ?? null;
}
function eventSeq(snapshot, id) {
  return snapshot.eventLog.find(e => e.id === id)?.seq ?? null;
}
function check(name, ok, detail = '') {
  return { name, ok: Boolean(ok), detail: typeof detail === 'string' ? detail : JSON.stringify(detail) };
}

/** 对照 inputs.json 两个 replay 的既定业务结局做断言（纯快照评估）。 */
export function evaluateBranch(snapshot, branchId) {
  const checks = [];
  const q1 = findOrder(snapshot, 'Q1');
  const q2 = findOrder(snapshot, 'Q2');
  const add = (name, ok, detail = '') => checks.push(check(name, ok, detail));

  add('接入归约无业务错误', snapshot.counts.ingestErrors === 0,
    snapshot.ingestErrors.map(e => `${e.id}:${e.code}`));
  add('线体状态与笼车状态分离（快照含 lines 与 docks 两套）',
    Array.isArray(snapshot.lines) && snapshot.lines.length === 3 &&
    Array.isArray(snapshot.docks) && snapshot.docks.length === 2);

  const custodyP1 = snapshot.custody.find(c => c.parcelId === 'P1');
  add('人工取出的实物 P1 保管人可查（lead）', custodyP1?.holder === 'lead', custodyP1);

  if (branchId === REPLAY_IDS.GROUP_EAST) {
    const ge = q1?.groupHandover;
    add('Q1 成组两件在东点一次交接完成',
      q1?.status === 'completed' && q1.deliveredCount === 2 &&
      q1.delivered.map(d => d.parcelId).sort().join(',') === 'P1,P2' &&
      ge?.id === 'ga2' && ge.dockId === 'dock-east' && ge.cageId === 'C2' &&
      ge.at === 13 && ge.shift === 'peak', ge);
    add('Q1 计费件数=2，依据 ga2 独立笼车交接',
      q1?.settlement.chargeablePieces === 2 &&
      q1.settlement.valid.every(v => v.handoverId === 'ga2'), q1?.settlement);
    add('Q2 东点被占后 t=14 错过首选窗口且不允许改约，走退款',
      q2?.deliveredCount === 0 && q2.missing.join(',') === 'P3' &&
      q2.outcome.missedAt === 14 &&
      q2.refunds.some(r => r.id === 'ga4' && r.option === 'refund') &&
      q2.status === 'refunded',
      { status: q2?.status, outcome: q2?.outcome, refunds: q2?.refunds });
    const ga1 = snapshot.acceptances.find(a => a.id === 'ga1');
    add('ga1 accepted-slot 占东点并由 ga2 交接闭环',
      ga1?.orderId === 'Q1' && ga1.dockId === 'dock-east' &&
      ga1.status === 'handed' && ga1.handoverId === 'ga2', ga1);
    add('本分支没有给 Q1 许西点（gb3 不发生）',
      !snapshot.acceptances.some(a => a.dockId === 'dock-west' && a.orderId === 'Q1'));
    const ga5 = findReq(snapshot, 'ga5');
    add('ga5 Q3 aux 投放请求：线体可进但无合规交接去处',
      ga5?.line === 'aux' && ga5.response.line.canEnter === true &&
      ga5.response.hasCompliantHandover === false &&
      ga5.response.verdict.feedLine === 'go' &&
      ga5.response.verdict.handover === 'none-compliant', ga5?.response?.verdict);
  }

  if (branchId === REPLAY_IDS.INDEPENDENT_EAST) {
    const gb2 = q2?.handovers.some(h => h.id === 'gb2' && h.dockId === 'dock-east' &&
      h.cageId === 'C2' && h.at === 13 && h.shift === 'peak');
    add('Q2 独立件在东点按时交接 1/1（gb2）',
      q2?.status === 'completed' && q2.deliveredCount === 1 &&
      q2.delivered[0]?.parcelId === 'P3' && gb2, q2?.handovers);
    const gb1 = snapshot.acceptances.find(a => a.id === 'gb1');
    add('gb1 东点位置归 Q2 并由 gb2 闭环',
      gb1?.orderId === 'Q2' && gb1.status === 'handed' && gb1.handoverId === 'gb2', gb1);
    const amendment = q1?.arrangements.find(a => a.id === 'arr-gb3');
    const primary = q1?.arrangements.find(a => a.kind === 'primary');
    const q1NoEast = q1?.handovers.every(h => h.dockId !== 'dock-east');
    add('Q1 首选窗未在东点交件；gb3 客户确认后取得西点改约安排，原承诺保留',
      q1NoEast && amendment?.kind === 'fallback' && amendment.status === 'active' &&
      amendment.dockId === 'dock-west' && primary?.status === 'superseded' &&
      primary.supersededBy === 'arr-gb3',
      q1?.arrangements.map(a => ({ id: a.id, kind: a.kind, status: a.status, dockId: a.dockId })));
    const gb3 = snapshot.acceptances.find(a => a.id === 'gb3');
    add('gb3 同时占西点并由 gb4 晚班成组交接闭环',
      gb3?.orderId === 'Q1' && gb3.dockId === 'dock-west' && gb3.cageId === 'C3' &&
      gb3.shift === 'late' && gb3.status === 'handed' && gb3.handoverId === 'gb4', gb3);
    const gb4 = q1?.groupHandover;
    add('Q1 两件在西点同一班次一次交接完成（gb4 [P1,P2]@17）',
      q1?.status === 'completed' &&
      q1.delivered.map(d => d.parcelId).sort().join(',') === 'P1,P2' &&
      gb4?.id === 'gb4' && gb4.at === 17 && gb4.shift === 'late' && gb4.cageId === 'C3', gb4);
    add('Q1 改约结算按新窗口 [16,18) 计 2 件；原承诺仍留历史',
      q1?.settlement.chargeablePieces === 2 &&
      q1.settlement.valid.every(v => v.handoverId === 'gb4') &&
      q1.arrangements.length === 2, q1?.settlement);
    const gb5 = findReq(snapshot, 'gb5');
    const seqGb5 = eventSeq(snapshot, 'gb5');
    const seqGb4 = eventSeq(snapshot, 'gb4');
    add('gb5 下一次投放请求按数组顺序在 gb4 实际交接之前办理',
      seqGb5 != null && seqGb4 != null && seqGb5 < seqGb4, { seqGb5, seqGb4 });
    add('gb5 Q3 main 投放请求：主线可进，西点已被 Q1 占用且不受理 Q3 → 无合规交接',
      gb5?.line === 'main' && gb5.response.line.canEnter === true &&
      gb5.response.hasCompliantHandover === false &&
      gb5.response.verdict.feedLine === 'go' &&
      gb5.response.verdict.handover === 'none-compliant', gb5?.response?.verdict);
  }

  return checks;
}

/** d2 原历史单独核对：部分实交只计 P1，P2 为未交份额；脉冲/闸门资料不增记。 */
export function evaluateHistoryReconcile(snapshot) {
  const checks = [];
  const q1 = snapshot.orders.find(o => o.id === 'Q1');
  checks.push(check('d2 是 Q1 的部分笼车交接：仅 P1 计入已完成',
    q1?.handovers.some(h => h.id === 'd2' && h.parcels.join(',') === 'P1') &&
    q1.deliveredCount === 1 &&
    q1.delivered[0]?.parcelId === 'P1' &&
    q1.missing.join(',') === 'P2',
    { delivered: q1?.delivered, missing: q1?.missing }));
  checks.push(check('d2 结算计件=1（读头两次脉冲/闸门应答/满格均不计）',
    q1?.settlement.chargeablePieces === 1 &&
    q1.settlement.valid[0]?.handoverId === 'd2', q1?.settlement));
  return checks;
}
