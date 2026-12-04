// 峰时窗口分配决策分析（纯读模型）。
//
// 决策时点 t=11 的现场：
// - Q1 成组单（mustGroup，2 件，同一班次交接）：P1 已被班组从回流带人工捞起、
//   由 lead 保管（a2），a3 明确 P1+P2 ready-together（P2 已 ready-for-dock，en4）；
//   客户承诺 q1-early 首选窗口终于 14（终点不含），允许 18 前补班但须客户确认。
// - Q2 独立件 P3 走 aux 独立线（与主线无共用回流），en5/a4 已 ready；
//   q2-early 首选终于 14，fallbackAllowed=false，逾期只能退款（a6）。
// - dock-east（C2，[11,14]，peak 班，uses=1）是主线/独立线末端可共用的交接点，
//   但一个时窗只允许交接一张订单；dock-west（C3 仅受理 Q1，[16,18]，late 班）
//   是 Q1 的潜在补班点，且 a5 仅为可提议、gb3 才是客户接受。
import { inHalfOpen } from './domain.mjs';

function pieceReadiness(engine, orderView, at) {
  const fact = engine.state.facts.readyTogether
    .filter(f => f.order === orderView.id)
    .sort((a, b) => (b.at ?? 0) - (a.at ?? 0))[0] ?? null;
  return orderView.parcelIds.map(pid => {
    const p = engine.parcelView(pid);
    const physicalReady = p && ['ready-at-dock', 'manual-held', 'staged', 'handed'].includes(p.status);
    const inTogetherFact = Boolean(fact && fact.parcels.includes(pid));
    return {
      parcelId: pid,
      status: p?.status ?? 'unknown',
      custodian: p?.custodian?.holder ?? fact?.holder ?? null,
      physicalReady: Boolean(physicalReady || inTogetherFact),
      evidence: [
        ...(p?.evidence ?? []).slice(-4),
        ...(fact ? [fact.id] : []),
      ].filter(Boolean),
    };
  });
}

export function analyzeDecision(engine, at = 11) {
  const state = engine.state;
  const orderIds = [...state.orders.keys()];
  const orderAnalysis = {};

  for (const oid of orderIds) {
    const ov = engine.orderView(oid);
    const readiness = pieceReadiness(engine, ov, at);
    const readyCount = readiness.filter(r => r.physicalReady).length;
    const commitment = [...state.commitments.values()].find(c => c.order === oid) ?? null;
    const activeArrangement = ov.arrangements.find(a => a.status === 'active') ?? ov.arrangements.at(-1) ?? null;
    orderAnalysis[oid] = {
      orderId: oid,
      mustGroup: ov.mustGroup,
      qty: ov.qty,
      deliveredCount: ov.deliveredCount,
      missing: ov.missing,
      readiness,
      allReady: readiness.length === ov.qty && readyCount === ov.qty,
      commitment: commitment ? {
        id: commitment.id,
        acceptedAt: commitment.acceptedAt,
        preferredUntil: commitment.preferredUntil,
        fallbackUntil: commitment.fallbackUntil,
        fallbackAllowed: commitment.fallbackAllowed,
        fallbackRequiresAcceptance: commitment.fallbackRequiresAcceptance,
        compensationIfLate: commitment.compensationIfLate,
      } : null,
      activeArrangement: activeArrangement ? { id: activeArrangement.id, kind: activeArrangement.kind, window: activeArrangement.window, status: activeArrangement.status } : null,
    };
  }

  // 当前时窗（决策时刻已开放）与未来补班窗口分别评估。
  const dockCandidates = [...state.docks.values()].map(d => {
    const view = engine.dockView(d.id, null, at);
    const spanOpenNow = inHalfOpen(d.span, at);
    const compatibleOrders = [];
    for (const oid of orderIds) {
      const oa = orderAnalysis[oid];
      const cage = d.cages.map(cid => state.cages.get(cid)).find(c => c?.accepts.includes(oid));
      if (!cage) continue;
      const fitsQty = cage.capacity == null || cage.capacity >= oa.qty - engine.orderView(oid).deliveredCount;
      compatibleOrders.push({
        orderId: oid,
        cageId: cage.id,
        cageCapacity: cage.capacity,
        fitsQty,
        ready: oa.allReady,
        mustGroup: oa.mustGroup,
        // 该单在此时窗内完成所需的一次交接是否能覆盖全部未交件
        singleHandoverCoversGroup: !oa.mustGroup || (oa.readiness.every(r => r.physicalReady) && fitsQty),
      });
    }
    const occupied = view.acceptances.filter(a => a.status !== 'cancelled');
    return {
      dockId: d.id, span: [...d.span], shift: d.shift, quota: d.uses,
      spanOpenAtDecision: spanOpenNow,
      at,
      occupiedBy: occupied.map(a => ({ orderId: a.orderId, shift: a.shift, status: a.status, acceptedAt: a.acceptedAt })),
      freePosition: occupied.length < d.uses,
      compatibleOrders,
    };
  });

  const east = dockCandidates.find(d => d.dockId === 'dock-east') ?? null;
  const west = dockCandidates.find(d => d.dockId === 'dock-west') ?? null;

  const q1 = orderAnalysis.Q1 ?? null;
  const q2 = orderAnalysis.Q2 ?? null;

  // 两种现实可行的值班员选择（与 inputs.json 的两个 replay 分支一一对应）。
  const resolutions = [];

  if (east) {
    const q1Fit = east.compatibleOrders.find(c => c.orderId === 'Q1');
    const q2Fit = east.compatibleOrders.find(c => c.orderId === 'Q2');

    resolutions.push({
      id: 'reserve-east-for-group-Q1',
      chosen: { dockId: 'dock-east', orderId: 'Q1', cageId: q1Fit?.cageId ?? 'C2' },
      feasible: Boolean(east.freePosition && q1Fit?.ready && q1Fit.fitsQty && q1Fit.singleHandoverCoversGroup),
      label: '为已在办的成组单 Q1 保留东点位置（两件同一班次一次交接）',
      expectedFollowUp: 'group-in-east：ga1 accepted-slot → ga2 docked [P1,P2]@13 → Q2 ga3 missed@14 → ga4 refund@15 → ga5 Q3 投放请求@16',
      outcomes: {
        Q1: '首选窗口 [0,14) 内一次成组交接 2/2，峰时有效件 2，承诺 q1-early 按时',
        Q2: '东点配额被占；西点 C3 不受理 Q2 且 q2-early 不允许迟交 → t=14 失去本次交接，按 a6/ga4 走退款补偿',
      },
      independentDuringReservation: q2 ? analyzeIndependentDestinations(engine, at, 'Q2', { reservedDock: 'dock-east' }) : null,
    });

    resolutions.push({
      id: 'reserve-east-for-independent-Q2',
      chosen: { dockId: 'dock-east', orderId: 'Q2', cageId: q2Fit?.cageId ?? 'C2' },
      feasible: Boolean(east.freePosition && q2Fit?.ready && q2Fit.fitsQty),
      label: '把东点给独立件 Q2（P3 已在 aux 末端就绪）',
      expectedFollowUp: 'independent-in-east：gb1 accepted-slot Q2@12 → gb2 docked P3@13 → gb3 客户接受 Q1 西点改约@14 → gb5 Q3 主线投放请求@16 → gb4 Q1 成组西点交接 [P1,P2]@17',
      outcomes: {
        Q2: '首选窗口内独立交接 1/1，按时完成',
        Q1: '首选 14 前无东点；只能依 a5 提议、经 gb3 客户确认后改到 dock-west [16,18]（C3 仅受理 Q1，late 班），gb4 同班次成组交两件；原承诺留历史',
      },
      independentDuringReservation: null,
      groupFallbackPath: west ? {
        offerFact: state.facts.offers.find(f => f.order === 'Q1' && f.dock === 'dock-west') ?? null,
        requiresCustomerAcceptance: Boolean(q1?.commitment?.fallbackRequiresAcceptance),
        futureDock: { dockId: west.dockId, span: west.span, shift: west.shift, cage: west.compatibleOrders.find(c => c.orderId === 'Q1')?.cageId ?? 'C3' },
      } : null,
    });
  }

  // 推荐：在两件都已 ready-together、成组必须同班次、而独立件无迟交出路时，
  // 把唯一峰时交接位置留给成组单可使窗口内有效计件最大（2 vs 1），且独立件有退款约定。
  const recommendation = 'reserve-east-for-group-Q1';
  const rationale = [
    'dock-east 在 [11,14) 只有 1 个交接位置（uses=1），一窗一单；',
    'Q1 是 mustGroup 两件同班次交接，a3 证明 P1（lead 实持）与 P2（ready-for-dock）可一起交，C2 容量 2 满足；',
    'Q2 虽也就绪且可走东点，但 q2-early fallbackAllowed=false，错过 14 后无合规交接去处，仅有 refund 补偿；',
    '把东点给 Q1 可在服务窗内计入 2 件有效件（客户预订的峰时吞吐按笼车有效件计），给 Q2 的损失以约定退款闭环；',
    '若现场更优先保 Q2 的到点承诺，可选择第二方案，但 Q1 必须取得客户对西点补班的确认（gb3）后才成立。',
  ];

  return {
    at,
    windowConvention: '客户窗口终点不含：[start,end)，t===end 即窗外（ga3@14 即 missed）',
    decisionFacts: {
      available: state.facts.available,
      held: state.facts.held,
      readyTogether: state.facts.readyTogether,
      offers: state.facts.offers,
      exceptions: state.facts.exceptions,
    },
    docks: dockCandidates,
    orders: orderAnalysis,
    resolutions,
    recommendation,
    rationale,
    shiftDurabilityNote: 'accepted-slot 跨班次持久；换班或换笼车都不会释放/重建窗口配额，也不能把已确认位置重新许给另一单。',
  };
}

/** 值班员为成组单保留东点期间，独立件 Q2 是否还有合规交接去处。 */
function analyzeIndependentDestinations(engine, at, orderId, { reservedDock }) {
  const docks = [...engine.state.docks.values()];
  const destinations = [];
  for (const d of docks) {
    const view = engine.dockView(d.id, orderId, at);
    const cageCompatible = d.cages.some(cid => engine.state.cages.get(cid)?.accepts.includes(orderId));
    const isReserved = d.id === reservedDock;
    const blockedReasons = view.blockers.map(b => b.code);
    // 决策分析是“假设东点已被成组单保留”的前瞻判断：该点在本推演中不再向独立件开放，
    // 即使决策时点的引擎状态里 accepted-slot 尚未落账（实际落账见 replay ga1）。
    let compliant = view.canReceiveOrder === true;
    if (isReserved) {
      compliant = false;
      if (!blockedReasons.includes('DOCK_WINDOW_OCCUPIED')) blockedReasons.push('RESERVED_BY_GROUP_DECISION');
    }
    destinations.push({
      dockId: d.id, span: [...d.span], shift: d.shift,
      cageCompatible,
      openAtDecision: view.spanOpen,
      positionFree: view.acceptances.filter(a => a.status !== 'cancelled').length < d.uses,
      compliant,
      blockedReasons,
      note: isReserved ? '已被成组单 Q1 的 accepted-slot 保留（一窗一单）' : undefined,
    });
  }
  const commitment = [...engine.state.commitments.values()].find(c => c.order === orderId);
  const hasFallback = Boolean(commitment?.fallbackAllowed);
  const compliant = destinations.filter(d => d.compliant);
  return {
    orderId,
    reservedDock,
    destinations,
    hasFallbackWindow: hasFallback,
    compliantDestinations: compliant.map(d => d.dockId),
    answer: compliant.length
      ? `保留期间 ${orderId} 仍有合规去处：${compliant.map(d => d.dockId).join('、')}`
      : `保留期间 ${orderId} 没有合规的交接去处：东点被 Q1 占用；其余窗口/笼车不受理该单或已关；且承诺不允许迟交。值班员须在“让 Q2 用东点”与“Q2 逾期走退款”之间明确决策。`,
  };
}
