// inputs.json 现场资料的选择/拆分规则。
//
// 决策检查的标准做法（README「同时办理的现场资料」）：
// 用选择前 allocatorFacts 与“en4、en5 已到达而 d2 尚未到达”的前序资料做同一次决策，
// 然后各自追加一个 replay 分支的 after（严格按数组顺序，不与原历史 d2 混用）。

export const DECISION_AT = 11;

// 定义性流先入账（拓扑/工单/笼车/窗口/承诺）。
export const DEFINITION_STREAMS = ['lines', 'orders', 'cages', 'dockSlots', 'commitments'];

// 带业务时间的事件流；合并排序时的稳定次序（同时刻让“入线”先于“读头脉冲”，
// 使 g1@3 能关联到 en1 放置的 P1）。
export const TIMED_STREAM_ORDER = ['entry', 'sorter', 'chutes', 'manual', 'allocatorFacts'];

/**
 * 决策前资料：返回 [{stream, record}]。
 * - 定义流全量；
 * - 事件流只取 at <= decisionAt 的记录（d2@13 被排除，a1..a6/en4/en5@11 保留）；
 * - 事件按业务时间稳定合并（同一数组内部的乱序到达仍由接入层原样处理并保留证据）。
 */
export function preDecisionEvents(input, decisionAt = DECISION_AT) {
  const out = [];
  for (const stream of DEFINITION_STREAMS) {
    for (const record of input[stream] ?? []) out.push({ stream, record });
  }
  const timed = [];
  TIMED_STREAM_ORDER.forEach((stream, streamOrder) => {
    (input[stream] ?? []).forEach((record, index) => {
      if (Number.isFinite(record.at) && record.at > decisionAt) return;
      timed.push({ stream, record, streamOrder, index });
    });
  });
  timed.sort((a, b) =>
    (a.record.at ?? 0) - (b.record.at ?? 0) ||
    a.streamOrder - b.streamOrder ||
    a.index - b.index);
  for (const t of timed) out.push({ stream: t.stream, record: t.record });
  return out;
}

/** 某个回放分支的后续来件，严格按 after 数组顺序（gb5 在 gb4 之前办理）。 */
export function replayAfter(input, replayId) {
  const envelope = (input.replays ?? []).find(r => r.id === replayId);
  if (!envelope) throw new Error(`未知回放分支：${replayId}`);
  return envelope.after.map(record => ({ stream: 'replay-after', record }));
}

export const REPLAY_IDS = Object.freeze({
  GROUP_EAST: 'group-in-east',
  INDEPENDENT_EAST: 'independent-in-east',
});

/**
 * 把一份完整现场资料拆成三个可分别启动的终端通道文件内容：
 * - readheads 读头通道：sorter（格序脉冲/执行器应答/带包号回流）
 * - line 分拣线通道：lines/entry/chutes/cages/dockSlots
 * - team 班组通道：orders/commitments/manual/allocatorFacts/replays
 * 每个分片本身仍是 station.mjs 可直接服务的 { stream: records } 资料对象。
 */
export function splitChannels(input) {
  return {
    readheads: { sorter: input.sorter ?? [] },
    line: {
      lines: input.lines ?? [],
      entry: input.entry ?? [],
      chutes: input.chutes ?? [],
      cages: input.cages ?? [],
      dockSlots: input.dockSlots ?? [],
    },
    team: {
      orders: input.orders ?? [],
      commitments: input.commitments ?? [],
      manual: input.manual ?? [],
      allocatorFacts: input.allocatorFacts ?? [],
      replays: input.replays ?? [],
    },
  };
}

/** 仅用于事后核对的原历史部分交接 d2（单独使用，不与任何 replay 混用）。 */
export function historyPartialHandover(input) {
  return (input.chutes ?? []).find(r => r.kind === 'docked' && r.id === 'd2') ?? null;
}
