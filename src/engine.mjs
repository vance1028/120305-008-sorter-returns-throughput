// 分拣单办理核心引擎（纯 Node 内置模块，无外部依赖）。
//
// 设计要点（对应现场规格，见 README 与 docs/IMPLEMENTATION.md）：
// 1. 来件只增不改：每条资料以 stream#id 去重，按到达顺序归约；乱序/断连补来的旧脉冲
//    照样入账并保留证据（业务时间 at 仅用于窗口判定，游标/到达顺序不是业务时间）。
// 2. 完成量与计费只认“独立笼车交接”（chutes.docked / replay docked，含 cage+idIn）；
//    闸门 diverterAck、chutes.full、读头 passed 脉冲、receipt 一律不产生完成或费用。
// 3. 同一个实物包被两个读头读到、或同一格在不同 boot 循环被重用，都按“实物”去重，
//    不按脉冲次数增记。
// 4. 线体可进（lineAvailability）与笼车可收（dockView/intakeAvailability）是两套状态，
//    永不合并成一个布尔。
// 5. 回流归属未知只产生 unknown 格负载（仍占实际槽位），不会把整条线判满；
//    操作员实捞未明包可登记新一轮交接，并产生 cell-cleared 通知说明原未明格哪部分已清。
// 6. accepted-slot 是跨班次持久的交接位置占用；换笼车/换班不能绕过窗口配额或重新许诺。
// 7. 成组单改约必须有客户 fallback-accepted 才成为新安排；原承诺保留历史。
import { DomainError, PARCEL, ACCEPTANCE, inHalfOpen, cellKey, describeCell, nextId } from './domain.mjs';

const PULSE_TIME_TOLERANCE = 2; // 合成资料的时间粒度下，脉冲与入线事件的关联容差
const DEFINITION_STREAMS = new Set(['lines', 'orders', 'cages', 'dockSlots', 'commitments']);

export class SortingOrderEngine {
  constructor({ now = 0, onNotice = null } = {}) {
    this.state = {
      currentTime: now,
      seq: 0,
      events: [],
      seen: new Set(),
      ingestErrors: [],
      // 定义性资料
      lines: new Map(),
      orders: new Map(),
      cages: new Map(),
      docks: new Map(),       // dockSlots：实物交接窗口
      commitments: new Map(),
      arrangements: new Map(), // 客户承诺下的办理安排（原班 + 改约）
      // 实物与作业
      parcels: new Map(),
      handovers: new Map(),    // 笼车交接证据，key=交接资料 id
      acceptances: new Map(), // 交接位置占用（accepted-slot / fallback-accepted）
      refunds: new Map(),
      rounds: new Map(),      // 人工捞起后登记的新一轮交接
      lifts: [],
      slotCells: new Map(),    // 线体格口在某个 boot 循环中的实际负载
      signalLog: [],
      routeAcks: [],
      chuteEvents: [],
      facts: { available: [], held: [], readyTogether: [], offers: [], exceptions: [] },
      entryRequests: [],
      shifts: [],
      notices: [],
      orderOutcomes: new Map(), // orderId -> { missedAt?, refundAt?, ... }
      onNotice,
    };
  }

  // ---------------------------------------------------------------- 摄入

  /**
   * 应用一条原始现场资料。meta.stream 标明来自哪条协议流（读头/分拣线/班组）。
   * 事件类资料以 stream#id 幂等去重；定义性资料流（lines/orders/cages/dockSlots/
   * commitments）允许同 id 修订（如笼车临时挂到交接点），以 upsert 方式生效。
   * 业务事件类资料在归约中出错时记录到 ingestErrors 而不中断整批；
   * 操作员动作请直接调用下面的强类型方法（错误以 DomainError 抛出）。
   */
  applyRaw(record, meta = {}) {
    if (!record || typeof record !== 'object' || Array.isArray(record)) {
      throw new DomainError('BAD_RECORD', '来件必须是 JSON 对象');
    }
    const stream = meta.stream || record._stream || 'unknown';
    const id = record.id != null ? String(record.id) : null;
    const dedupeKey = id ? `${stream}#${id}` : `noid#${this.state.seq + 1}`;
    const isDefinition = DEFINITION_STREAMS.has(stream);
    const isUpsert = meta.upsert === true || isDefinition;
    if (id && !isUpsert && this.state.seen.has(dedupeKey)) {
      return { duplicate: true, key: dedupeKey };
    }
    if (id) this.state.seen.add(dedupeKey);

    const event = { seq: ++this.state.seq, stream, ...record };
    this.state.events.push(event);
    if (Number.isFinite(record.at)) {
      this.state.currentTime = Math.max(this.state.currentTime, record.at);
    }
    try {
      this.#dispatch(event);
    } catch (err) {
      if (err instanceof DomainError) {
        this.state.ingestErrors.push({
          seq: event.seq, id, stream, code: err.code, message: err.message,
          details: err.details ?? {},
        });
      } else {
        throw err;
      }
    }
    return { duplicate: false, event };
  }

  async applyMany(records) {
    const out = [];
    for (const r of records) out.push(this.applyRaw(r.record ?? r, { stream: r.stream }));
    return out;
  }

  #dispatch(e) {
    switch (e.stream) {
      case 'lines': return this.#upsertLine(e);
      case 'orders': return this.#upsertOrder(e);
      case 'cages': return this.#upsertCage(e);
      case 'dockSlots': return this.#upsertDock(e);
      case 'commitments': return this.#upsertCommitment(e);
      case 'sorter': return this.#handleSignal(e);
      case 'entry': return this.#handleEntry(e);
      case 'chutes': return this.#handleChute(e);
      case 'manual': return this.#handleManualRecord(e);
      case 'allocatorFacts': return this.#handleFact(e);
      case 'replays': return null; // 回放信封只是容器，后续 after 以 replay-after 流逐条输入
      default: return this.#handleKindEvent(e);
    }
  }

  #handleKindEvent(e) {
    switch (e.kind) {
      case 'accepted-slot':
        return this.reserveSlot({
          orderId: e.order, dockId: e.dock, at: e.at ?? null,
          shift: e.shift ?? null, evidenceId: e.id, source: 'site-event',
        });
      case 'fallback-accepted':
        return this.acceptFallback({
          orderId: e.order, dockId: e.dock, at: e.at ?? null,
          evidenceId: e.id, source: 'customer-confirmation',
        });
      case 'missed-window':
        return this.markWindowMissed({ orderId: e.order, at: e.at ?? null, evidenceId: e.id });
      case 'refund-accepted':
        return this.addRefund({ orderId: e.order, at: e.at ?? null, evidenceId: e.id });
      case 'docked':
        return this.#applyDocked(e, { strict: false });
      case 'next-entry-request':
        return this.registerEntryRequest({ orderId: e.order, line: e.line, at: e.at ?? null, evidenceId: e.id });
      case 'shift-changed':
        return this.changeShift({ fromShift: e.from, toShift: e.to, at: e.at ?? null, by: e.by ?? null, evidenceId: e.id });
      case 'manual-lift':
        return this.registerManualLift({
          slot: e.slot, line: e.line ?? null, boot: e.boot ?? null,
          parcel: e.parcel ?? null, holder: e.holder ?? null, at: e.at ?? null,
          note: e.note ?? null, evidenceId: e.id,
        });
      default:
        // 未知但合法的来件种类：留痕，不臆造状态
        return null;
    }
  }

  // ---------------------------------------------------------------- 定义资料

  #upsertLine(e) {
    this.state.lines.set(e.id, { id: e.id, merge: e.merge ?? null, slots: Number(e.slots ?? 0) });
  }

  #upsertOrder(e) {
    const def = {
      id: e.id,
      mustGroup: Boolean(e.mustGroup),
      parcels: Array.isArray(e.parcels) ? [...e.parcels] : [],
      window: Array.isArray(e.window) ? [...e.window] : null,
      qty: Number.isInteger(e.qty) ? e.qty : (e.parcels?.length ?? 0),
    };
    this.state.orders.set(e.id, def);
    for (const pid of def.parcels) {
      const p = this.#getParcel(pid);
      if (!p.orderId) p.orderId = e.id;
      p.history.push({ at: e.at ?? null, kind: 'order-registered', detail: { orderId: e.id }, eventId: e.id });
    }
  }

  #upsertCage(e) {
    this.state.cages.set(e.id, {
      id: e.id,
      accepts: Array.isArray(e.accepts) ? [...e.accepts] : [],
      capacity: Number.isInteger(e.capacity) ? e.capacity : null,
      handoverSpans: Array.isArray(e.handoverSpans) ? e.handoverSpans.map(s => [...s]) : [],
    });
  }

  #upsertDock(e) {
    // uses = 该交接窗口在其时段内允许的交接次数（配额）。现场两个窗口均为 1：
    // 一个时窗只允许交接一张订单；实际占用以 accepted-slot / docked 来件为准。
    this.state.docks.set(e.id, {
      id: e.id,
      cages: Array.isArray(e.cages) ? [...e.cages] : [],
      span: Array.isArray(e.span) ? [...e.span] : [null, null],
      uses: Number.isInteger(e.uses) ? e.uses : 1,
      shift: e.shift ?? null,
    });
  }

  #upsertCommitment(e) {
    this.state.commitments.set(e.id, { ...e });
    const arrId = `${e.id}#primary`;
    if (!this.state.arrangements.has(arrId)) {
      const order = this.state.orders.get(e.order);
      this.state.arrangements.set(arrId, {
        id: arrId,
        commitmentId: e.id,
        orderId: e.order,
        kind: 'primary',
        window: order?.window ? [...order.window] : null,
        acceptedAt: e.acceptedAt ?? null,
        preferredUntil: e.preferredUntil ?? null,
        fallbackUntil: e.fallbackUntil ?? null,
        fallbackAllowed: Boolean(e.fallbackAllowed),
        fallbackRequiresAcceptance: Boolean(e.fallbackRequiresAcceptance),
        compensationIfLate: e.compensationIfLate ?? null,
        status: 'active', // active | superseded | missed | completed
        supersededBy: null,
        history: [{ at: e.acceptedAt ?? null, action: 'commitment-accepted', commitmentId: e.id }],
      });
    }
  }

  // ---------------------------------------------------------------- 实物与轨迹

  #getParcel(pid) {
    let p = this.state.parcels.get(pid);
    if (!p) {
      p = {
        id: pid, orderId: this.#orderIdOfParcel(pid),
        status: PARCEL.REGISTERED,
        location: null,
        custodian: null,
        trail: [],
        evidence: [],
        pulses: [],
        handoverIds: [],
        roundIds: [],
        history: [],
      };
      this.state.parcels.set(pid, p);
    }
    return p;
  }

  #orderIdOfParcel(pid) {
    for (const o of this.state.orders.values()) {
      if (o.parcels.includes(pid)) return o.id;
    }
    return null;
  }

  #observe(p, at, location, kind, eventId) {
    p.location = location;
    p.trail.push({ at: at ?? null, ...location, kind });
    p.history.push({ at: at ?? null, kind, detail: location, eventId });
    if (eventId && !p.evidence.includes(eventId)) p.evidence.push(eventId);
  }

  #cell(line, slot, boot) {
    return this.state.slotCells.get(cellKey(line, slot, boot));
  }

  /** 清除某包在指定线体上仍占用的格口单元（回流改道/到达交接点/人工捞起时调用）。 */
  #clearCellsOfParcel(pid, { exceptKey = null, reason, at, evidenceId = null } = {}) {
    const cleared = [];
    for (const c of this.state.slotCells.values()) {
      if (c.status !== 'occupied') continue;
      if (c.key === exceptKey) continue;
      if (c.parcelId !== pid) continue;
      c.status = 'cleared';
      c.clearedReason = reason;
      c.clearedAt = at ?? null;
      c.clearedByEvidence = evidenceId;
      cleared.push(c.key);
    }
    return cleared;
  }

  // ---------------------------------------------------------------- 读头/分拣线信号

  #handleSignal(e) {
    this.state.signalLog.push(e);

    if (e.kind === 'diverterAck') {
      // 执行器应答只证明闸门动作/去向（route 常指向笼车编号），不是完成证据。
      this.state.routeAcks.push({
        id: e.id, unit: e.unit, slot: e.slot, route: e.route ?? null, at: e.at ?? null, eventId: e.id,
      });
      const c = this.#cell(e.unit, e.slot, e.boot);
      if (c) c.routeAck = { route: e.route ?? null, at: e.at ?? null, evidenceId: e.id };
      return;
    }

    if (e.kind !== 'passed' && e.kind !== 'return' && e.kind !== 'read') {
      return;
    }

    const key = cellKey(e.unit, e.slot, e.boot);
    const existing = this.state.slotCells.get(key);

    // 断连后补来的旧脉冲（如 g5 到达晚于 g4、业务时间更早）落在已清除的同循环格上：
    // 保留证据价值并归到原循环/原实物，但绝不复活已释放的真实槽位负载。
    if (e.kind === 'passed' && existing && existing.status === 'cleared') {
      existing.pulseCount += 1;
      existing.evidenceIds.push(e.id);
      existing.lateEvidenceIds ??= [];
      existing.lateEvidenceIds.push(e.id);
      if (existing.parcelId) {
        const p = this.#getParcel(existing.parcelId);
        p.pulses.push({
          eventId: e.id, kind: 'passed', boot: e.boot ?? null, slot: e.slot,
          at: e.at ?? null, attributed: true, confidence: 'high',
          reasons: ['late-backfill-same-slot-cycle'], late: true,
        });
        p.history.push({ at: e.at ?? null, kind: 'read-pulse-late', detail: { unit: e.unit, slot: e.slot, boot: e.boot, cellKey: key }, eventId: e.id });
      } else {
        existing.unknown = true;
        existing.notes.push({ at: e.at ?? null, reason: 'late-pulse-on-cleared-unknown-cell', eventId: e.id });
      }
      return;
    }

    let cell = existing;
    if (!cell) {
      cell = {
        key, line: e.unit, slot: e.slot, boot: e.boot ?? null,
        status: 'occupied', pulseCount: 0, firstAt: e.at ?? null, lastAt: e.at ?? null,
        parcelId: null, unknown: false, evidenceIds: [], notes: [], routeAck: null,
      };
      this.state.slotCells.set(key, cell);
    }
    cell.pulseCount += 1;
    cell.lastAt = e.at ?? cell.lastAt;
    cell.evidenceIds.push(e.id);

    if ((e.kind === 'return' || e.kind === 'read') && e.parcel) {
      // return：旧线回流事件但带包号；read：新读头直接读到实际包号。二者都是“已识别实物”的通过证据。
      const p = this.#getParcel(e.parcel);
      cell.parcelId = e.parcel;
      cell.unknown = false;
      p.pulses.push({ eventId: e.id, kind: e.kind, boot: e.boot ?? null, slot: e.slot, at: e.at ?? null, identified: true });
      if (e.kind === 'return') {
        this.#observe(p, e.at, { kind: 'return', line: e.unit, slot: e.slot, boot: e.boot ?? null }, 'return-pulse', e.id);
        // 未进目标笼车 → 回流带送到另一设备再试：释放主线原格，回流格记实际负载。
        this.#clearCellsOfParcel(e.parcel, { exceptKey: key, reason: 'rerouted-to-return', at: e.at, evidenceId: e.id });
      } else {
        this.#observe(p, e.at, { kind: 'line', line: e.unit, slot: e.slot, boot: e.boot ?? null, phase: 'new-read-head' }, 'read-head', e.id);
        if (p.status === PARCEL.REGISTERED) p.status = PARCEL.ON_LINE;
      }
      return;
    }

    // 旧光电 passed：格序 + 通过脉冲，本身没有包号，需要关联实物。
    const match = this.#attributePulse(e, cell);
    if (match) {
      cell.parcelId = match.parcelId;
      cell.unknown = false;
      const p = this.#getParcel(match.parcelId);
      p.pulses.push({
        eventId: e.id, kind: 'passed', boot: e.boot ?? null, slot: e.slot,
        at: e.at ?? null, attributed: true, confidence: match.confidence, reasons: match.reasons,
      });
      p.history.push({ at: e.at ?? null, kind: 'read-pulse', detail: { unit: e.unit, slot: e.slot, boot: e.boot, confidence: match.confidence, reasons: match.reasons }, eventId: e.id });
      if (p.status === PARCEL.REGISTERED) {
        p.status = PARCEL.ON_LINE;
        p.location = { kind: 'line', line: e.unit };
      }
    } else {
      // 归属未知：脉冲对应的格仍占实际负载，但不阻断整条线，也不产生完成。
      cell.unknown = true;
      cell.notes.push({ at: e.at ?? null, reason: 'no-identified-parcel-match', eventId: e.id });
    }
  }

  /**
   * 把匿名脉冲关联到实物。优先利用同一 (线,格,boot 循环) 已建立的归属
   * （两个读头/补来旧脉冲落在同一格循环时直接复用，绝不重复计件）；
   * 否则用同线、时间邻近、格序一致的入线/等位轨迹打分。
   */
  #attributePulse(e, cell) {
    if (cell.parcelId) {
      return { parcelId: cell.parcelId, confidence: 'high', reasons: ['same-slot-cycle-already-attributed'] };
    }
    let best = null;
    for (const p of this.state.parcels.values()) {
      if (p.status === PARCEL.HANDED) continue;
      let score = 0;
      const reasons = [];
      const sameLineTrail = p.trail.filter(t => t.line === e.unit);
      for (const t of sameLineTrail) {
        const dt = Math.abs((t.at ?? e.at) - (e.at ?? t.at));
        if (dt <= PULSE_TIME_TOLERANCE) {
          score += (PULSE_TIME_TOLERANCE + 1 - dt) * 2;
          reasons.push(`trail:${t.kind}@${t.at}(dt=${dt})`);
        }
        if (t.slot != null && e.slot != null && t.slot === e.slot) {
          score += 3;
          reasons.push(`slot=${e.slot}`);
        }
        if (t.boot != null && e.boot != null && t.boot === e.boot) {
          score += 2;
          reasons.push(`boot=${e.boot}`);
        } else if (t.boot != null && e.boot != null && t.boot !== e.boot) {
          // 不同设备循环（合流时同一格被前一轮/另一轮的包重用）不能混为同一轮
          score -= 8;
          reasons.push(`boot-mismatch ${t.boot}!=${e.boot}`);
        }
      }
      // 订单声明的包即使轨迹尚浅也给基础分（合成资料中 en 与 g 同时刻到达）
      if (p.orderId && sameLineTrail.length > 0) score += 1;
      if (score > 0 && (!best || score > best.score)) {
        best = { parcelId: p.id, score, confidence: score >= 6 ? 'high' : 'medium', reasons };
      }
    }
    return best;
  }

  // ---------------------------------------------------------------- 入线资料

  #handleEntry(e) {
    const p = this.#getParcel(e.parcel);
    if (!p.orderId) p.orderId = this.#orderIdOfParcel(e.parcel);
    if (e.kind === 'placed') {
      p.status = PARCEL.ON_LINE;
      this.#observe(p, e.at, { kind: 'line', line: e.line, phase: 'placed' }, 'entry-placed', e.id);
    } else if (e.kind === 'waiting') {
      p.status = PARCEL.WAITING_ENTRY;
      this.#observe(p, e.at, { kind: 'entry', line: e.line, phase: 'waiting' }, 'entry-waiting', e.id);
    } else if (e.kind === 'ready-for-dock') {
      p.status = PARCEL.READY_DOCK;
      this.#observe(p, e.at, { kind: 'dock', line: e.line, phase: 'ready-for-dock' }, 'ready-for-dock', e.id);
      // 到达交接准备位：输送格负载释放（实物仍在，只是离开了输送带槽位）。
      this.#clearCellsOfParcel(p.id, { reason: 'ready-for-dock', at: e.at, evidenceId: e.id });
    }
  }

  // ---------------------------------------------------------------- 滑槽/笼车交接证据

  #handleChute(e) {
    if (e.kind === 'full') {
      this.state.chuteEvents.push({ id: e.id, kind: 'full', cage: e.cage, at: e.at ?? null, eventId: e.id });
      const cage = this.state.cages.get(e.cage);
      if (cage) cage.lastFullAt = e.at ?? null;
      return;
    }
    if (e.kind === 'docked') {
      this.#applyDocked(e, { strict: false });
    }
  }

  /**
   * 登记一次“独立笼车交接”——完成量与计费的唯一权威依据。
   * 一条 docked 资料只对应一个工单、一次交接；idIn 是实际扫入笼车的包号。
   */
  #applyDocked(e, { strict }) {
    const handoverId = String(e.id);
    if (this.state.handovers.has(handoverId)) return this.state.handovers.get(handoverId);

    const cage = this.state.cages.get(e.cage) ?? { id: e.cage, accepts: [], capacity: null };
    let dockId = e.dock ?? null;
    if (!dockId) {
      const match = [...this.state.docks.values()].find(d =>
        d.cages.includes(e.cage) && (e.at == null || inHalfOpen(d.span, e.at)));
      dockId = match?.id ?? null;
    }
    const dock = dockId ? this.state.docks.get(dockId) : null;
    const conflicts = [];
    if (cage.accepts.length && !cage.accepts.includes(e.order)) {
      conflicts.push({ code: 'CAGE_ORDER_NOT_ACCEPTED', cageId: e.cage, orderId: e.order });
    }
    if (dock && e.at != null && !inHalfOpen(dock.span, e.at)) {
      conflicts.push({ code: 'HANDOVER_OUTSIDE_DOCK_SPAN', dockId, span: dock.span, at: e.at });
    }
    if (strict && conflicts.length) {
      throw new DomainError(conflicts[0].code, `笼车交接校验失败：${conflicts[0].code}`, { conflicts });
    }

    const parcels = Array.isArray(e.idIn) ? [...e.idIn] : [];
    for (const pid of parcels) this.#getParcel(pid);

    const h = {
      id: handoverId,
      evidenceId: e.id,
      stream: e.stream ?? null,
      dockId,
      cageId: e.cage,
      orderId: e.order,
      parcels,
      at: e.at ?? null,
      shift: e.shift ?? dock?.shift ?? null,
      conflicts,
    };
    this.state.handovers.set(handoverId, h);

    for (const pid of parcels) {
      const p = this.#getParcel(pid);
      const duplicateDelivery = p.handoverIds.length > 0;
      if (!p.handoverIds.includes(handoverId)) p.handoverIds.push(handoverId);
      p.status = PARCEL.HANDED;
      p.location = { kind: 'cage', cage: e.cage, dock: dockId };
      p.history.push({
        at: e.at ?? null, kind: 'cage-handover',
        detail: { handoverId, orderId: e.order, cage: e.cage, dockId, duplicateDelivery },
        eventId: e.id,
      });
      if (duplicateDelivery) {
        conflicts.push({ code: 'DUPLICATE_PARCEL_DELIVERY', parcelId: pid, handoverId });
      }
    }

    const acc = [...this.state.acceptances.values()]
      .find(a => a.orderId === e.order && a.dockId === dockId && a.status === ACCEPTANCE.RESERVED);
    if (acc) {
      acc.status = ACCEPTANCE.HANDED;
      acc.handoverId = handoverId;
    }
    return h;
  }

  /** 值班员/班组显式登记笼车交接（强校验）。 */
  registerHandover(input) {
    const { orderId, cageId, idIn, at = this.state.currentTime, dockId = null, shift = null, evidenceId = null } = input;
    if (!orderId || !cageId || !Array.isArray(idIn) || idIn.length === 0) {
      throw new DomainError('BAD_HANDOVER', '交接必须包含 orderId、cageId 与非空 idIn');
    }
    const e = {
      id: evidenceId ?? nextId('hd', this.state.seq + 1),
      kind: 'docked', order: orderId, dock: dockId, cage: cageId, idIn: [...idIn],
      at, shift,
    };
    this.applyRaw({ ...e, _domain: true }, { stream: 'operator' });
    // applyRaw 已做严格? 不——operator 流走 #handleKindEvent -> #applyDocked(strict:false)。
    // 这里再做一次强校验，把冲突抛给调用方。
    const h = this.state.handovers.get(e.id);
    if (!h) throw new DomainError('HANDOVER_NOT_RECORDED', '交接未入账');
    if (h.conflicts.length) {
      throw new DomainError(h.conflicts[0].code, `笼车交接校验失败：${h.conflicts[0].code}`, { conflicts: h.conflicts, handover: h });
    }
    return h;
  }

  // ---------------------------------------------------------------- 班组资料 / 人工捞取

  #handleManualRecord(e) {
    if (e.kind === 'lift') {
      return this.registerManualLift({
        slot: e.slot, line: e.line ?? null, boot: e.boot ?? null,
        parcel: e.parcel ?? null, holder: e.holder ?? null, at: e.at ?? null,
        evidenceId: e.id,
      });
    }
    return null;
  }

  /**
   * 操作员实际捞起一件（可能归属未明）实物：
   * - 释放对应未明格/回流格的真实负载；
   * - 登记保管人；
   * - 开一轮“新一轮交接”（return-retry round）；
   * - 产出 cell-cleared 通知，说明原未明格的哪一部分已清，可供另一处（合流/另一设备/
   *   对端终端）获知并释放容量。
   */
  registerManualLift(input) {
    const {
      slot, line = null, boot = null, parcel = null, holder = null,
      at = this.state.currentTime, note = null, evidenceId = null,
    } = input;
    if (slot == null || Number.isNaN(Number(slot))) {
      throw new DomainError('BAD_LIFT', '人工捞取必须指明格序 slot');
    }
    const slotNum = Number(slot);

    let cell = null;
    if (line && boot != null) cell = this.state.slotCells.get(cellKey(line, slotNum, boot));
    if (!cell && parcel) {
      // 已知包号：优先找该包仍占用的格（如 m1：P1 在 loop#2#u1）
      cell = [...this.state.slotCells.values()]
        .filter(c => c.status === 'occupied' && c.parcelId === parcel && c.slot === slotNum)
        .sort((a, b) => (b.lastAt ?? -Infinity) - (a.lastAt ?? -Infinity))[0] ?? null;
    }
    if (!cell) {
      cell = [...this.state.slotCells.values()]
        .filter(c => c.status === 'occupied' && c.slot === slotNum && (!line || c.line === line))
        .sort((a, b) => (b.lastAt ?? -Infinity) - (a.lastAt ?? -Infinity))[0] ?? null;
    }

    let pid = parcel || cell?.parcelId || null;
    let createdUnknown = false;
    if (!pid) {
      pid = nextId('P-UNKNOWN', this.state.seq + 1);
      createdUnknown = true;
      this.#getParcel(pid);
    }
    const p = this.#getParcel(pid);

    const cellRef = cell
      ? { key: cell.key, line: cell.line, slot: cell.slot, boot: cell.boot }
      : { line, slot: slotNum, boot };
    if (cell) {
      cell.status = 'cleared';
      cell.clearedReason = 'manual-lift';
      cell.clearedAt = at;
      cell.clearedBy = holder;
      cell.clearedByEvidence = evidenceId;
      if (!cell.parcelId) cell.parcelId = pid;
    }

    p.status = PARCEL.MANUAL_HELD;
    p.location = { kind: 'manual', line: cellRef.line, slot: slotNum, boot: cellRef.boot };
    if (holder) p.custodian = { holder, since: at, sourceEvidence: evidenceId ?? null };
    p.history.push({
      at, kind: 'manual-lift',
      detail: { slot: slotNum, line: cellRef.line, boot: cellRef.boot, holder, createdUnknown, cellKey: cellRef.key ?? null, note },
      eventId: evidenceId,
    });

    const liftId = evidenceId ? `lift-${evidenceId}` : nextId('lift', this.state.seq + 1);
    const lift = {
      id: liftId, parcelId: pid, slot: slotNum, line: cellRef.line, boot: cellRef.boot,
      holder, at, cellKey: cellRef.key ?? null, createdUnknown, evidenceId: evidenceId ?? null,
    };
    this.state.lifts.push(lift);

    const roundId = nextId('round', this.state.rounds.size + 1);
    const round = {
      id: roundId, parcelId: pid, originCell: cellRef, openedAt: at, holder,
      status: 'open', kind: 'new-handover-round', liftId, note,
    };
    this.state.rounds.set(roundId, round);
    if (!p.roundIds.includes(roundId)) p.roundIds.push(roundId);

    const clearedPart = describeCell(cellRef);
    const lineLoad = cellRef.line ? this.lineAvailability(cellRef.line, at) : null;
    const notice = {
      id: nextId('notice', this.state.notices.length + 1),
      kind: 'cell-cleared',
      at,
      cell: cellRef,
      clearedPart,
      parcelId: pid,
      unknownAttribution: createdUnknown || !p.orderId,
      holder,
      roundId,
      message: `操作员${holder ? `「${holder}」` : ''}捞起${createdUnknown || !p.orderId ? '归属未明' : ''}实物包 ${pid}：${clearedPart} 的占用已清除，真实槽位负载已释放；已登记新一轮交接 ${roundId}。请另一处（合流/对端设备）按此清格。`,
      lineLoadAfter: lineLoad ? { lineId: lineLoad.lineId, occupiedSlots: lineLoad.occupiedSlots, freeSlots: lineLoad.freeSlots, capacitySlots: lineLoad.capacitySlots } : null,
    };
    this.state.notices.push(notice);
    if (this.state.onNotice) {
      try { this.state.onNotice(notice); } catch { /* 通知旁路失败不影响办理 */ }
    }
    return { lift, round, notice, parcel: this.parcelView(pid) };
  }

  // ---------------------------------------------------------------- 班组决策事实

  #handleFact(e) {
    switch (e.kind) {
      case 'cage-window-available':
        this.state.facts.available.push({ id: e.id, dock: e.dock, at: e.at ?? null, acceptedOrder: e.acceptedOrder ?? null });
        return;
      case 'operator-held': {
        this.state.facts.held.push({ id: e.id, parcel: e.parcel, from: e.from ?? null, at: e.at ?? null, holder: e.holder ?? null });
        const p = this.#getParcel(e.parcel);
        p.custodian = { holder: e.holder ?? null, since: e.at ?? null, from: e.from ?? null, sourceEvidence: e.id };
        if (p.status === PARCEL.REGISTERED || p.status === PARCEL.ON_LINE) p.status = PARCEL.MANUAL_HELD;
        p.history.push({ at: e.at ?? null, kind: 'operator-held', detail: { from: e.from, holder: e.holder }, eventId: e.id });
        return;
      }
      case 'ready-together':
        this.state.facts.readyTogether.push({
          id: e.id, order: e.order, parcels: [...(e.parcels ?? [])], holder: e.holder ?? null, at: e.at ?? null,
        });
        for (const pid of e.parcels ?? []) {
          const p = this.#getParcel(pid);
          p.readyGroup = { orderId: e.order, at: e.at ?? null, holder: e.holder ?? null, factId: e.id };
          if (e.holder && p.status !== PARCEL.HANDED) {
            p.custodian = { holder: e.holder, since: e.at ?? null, sourceEvidence: e.id };
          }
          p.history.push({ at: e.at ?? null, kind: 'ready-together', detail: { orderId: e.order, holder: e.holder }, eventId: e.id });
        }
        return;
      case 'fallback-can-offer':
        // a5 只是“可以向客户提出后续时窗”，不是改约成立。
        this.state.facts.offers.push({ id: e.id, order: e.order, dock: e.dock, at: e.at ?? null, status: 'proposable' });
        return;
      case 'exception-handling-available':
        this.state.facts.exceptions.push({ id: e.id, order: e.order, option: e.option ?? null, at: e.at ?? null });
        return;
      default:
        return;
    }
  }

  // ---------------------------------------------------------------- 承诺 / 窗口占用 / 改约

  /**
   * 为订单在某个交接窗口登记位置占用（accepted-slot）。
   * 规则：
   * - 窗口配额 dock.uses（本场景=1），已有占用（含已交接）即不可被另一单占用；
   * - 同一订单重复确认幂等返回原占用；若试图换笼车改绑，则拒绝（跨班不能凭换笼车重新许诺）；
   * - 验收时间可以早于未来窗口开始（客户先确认、窗口后开）；晚于窗口终点则窗口已关。
   */
  reserveSlot(input) {
    const {
      orderId, dockId, cageId = null, at = this.state.currentTime,
      shift = null, by = null, evidenceId = null, source = 'operator-action',
    } = input;
    const dock = this.state.docks.get(dockId);
    if (!dock) throw new DomainError('UNKNOWN_DOCK', `未知交接窗口 ${dockId}`, { dockId });
    const order = this.state.orders.get(orderId);
    if (!order) throw new DomainError('UNKNOWN_ORDER', `未知工单 ${orderId}`, { orderId });

    let effectiveCage = cageId;
    if (effectiveCage) {
      if (!dock.cages.includes(effectiveCage)) {
        throw new DomainError('CAGE_NOT_AT_DOCK',
          `笼车 ${effectiveCage} 不在交接点 ${dockId} 的可用笼车列表 [${dock.cages.join(',')}] 中；换笼车不能改变窗口归属`,
          { dockId, cageId: effectiveCage, allowedCages: dock.cages });
      }
      const cage = this.state.cages.get(effectiveCage);
      if (cage && !cage.accepts.includes(orderId)) {
        throw new DomainError('CAGE_ORDER_NOT_ACCEPTED', `笼车 ${effectiveCage} 不受理工单 ${orderId}`, { cageId: effectiveCage, orderId });
      }
    } else {
      effectiveCage = dock.cages.find(cid => this.state.cages.get(cid)?.accepts.includes(orderId)) ?? null;
      if (!effectiveCage) {
        throw new DomainError('NO_COMPATIBLE_CAGE', `交接点 ${dockId} 没有受理 ${orderId} 的笼车`, { dockId, orderId, cages: dock.cages });
      }
    }

    if (Number.isFinite(at) && at >= dock.span[1]) {
      throw new DomainError('WINDOW_CLOSED', `交接窗口 ${dockId} [${dock.span}] 在 t=${at} 已关闭（终点不含）`, { dockId, span: dock.span, at });
    }

    const occupying = [...this.state.acceptances.values()]
      .filter(a => a.dockId === dockId && a.status !== ACCEPTANCE.CANCELLED);
    const sameOrder = occupying.find(a => a.orderId === orderId);
    if (sameOrder) {
      if (cageId && cageId !== sameOrder.cageId) {
        throw new DomainError('ACCEPTANCE_BOUND_ACROSS_SHIFTS',
          `工单 ${orderId} 已由${sameOrder.shift ? `「${sameOrder.shift}」班` : '原班'}取得窗口 ${dockId} 的受领确认（占用 ${sameOrder.id}，笼车 ${sameOrder.cageId}）；接替班不能凭换笼车重新许诺`,
          { existing: this.acceptanceView(sameOrder), requestedCage: cageId });
      }
      return { acceptance: this.acceptanceView(sameOrder), reaffirmed: true };
    }
    if (occupying.length >= dock.uses) {
      throw new DomainError('DOCK_WINDOW_OCCUPIED',
        `交接窗口 ${dockId} 配额 ${dock.uses} 已被占用：${occupying.map(a => `${a.orderId}@${a.shift ?? '?'}班(${a.id})`).join('、')}；一个时窗只允许交接一张订单`,
        { dockId, quota: dock.uses, occupants: occupying.map(a => this.acceptanceView(a)) });
    }

    const id = evidenceId ?? nextId('acc', this.state.seq + 1);
    if (this.state.acceptances.has(id)) {
      // 同证据重复提交（理论上 applyRaw 已去重，动作路径再兜底）
      return { acceptance: this.acceptanceView(this.state.acceptances.get(id)), reaffirmed: true };
    }
    const acc = {
      id, orderId, dockId, cageId: effectiveCage,
      span: [...dock.span], shift: shift ?? dock.shift ?? null,
      acceptedAt: at, acceptedBy: by, source,
      status: ACCEPTANCE.RESERVED, handoverId: null,
      future: Number.isFinite(at) && at < dock.span[0],
    };
    this.state.acceptances.set(id, acc);
    this.state.events.push({ seq: ++this.state.seq, stream: 'operator', kind: 'accepted-slot', ...acc });
    return { acceptance: this.acceptanceView(acc), reaffirmed: false };
  }

  /**
   * 客户确认后续时窗（gb3 fallback-accepted）才成为本次的新安排。
   * 原承诺安排保留历史并标记被改约取代；新安排同时占用目标窗口。
   */
  acceptFallback(input) {
    const { orderId, dockId, at = this.state.currentTime, evidenceId = null, by = 'customer', source = 'customer-confirmation' } = input;
    const commitment = [...this.state.commitments.values()].find(c => c.order === orderId);
    if (!commitment) throw new DomainError('UNKNOWN_COMMITMENT', `工单 ${orderId} 没有客户承诺`);
    if (!commitment.fallbackAllowed) {
      throw new DomainError('FALLBACK_NOT_ALLOWED',
        `工单 ${orderId} 的承诺 ${commitment.id} 不允许迟交改约；独立件过原窗口即失去本次交接，只能走约定的补偿（${commitment.compensationIfLate ?? '无'}）`,
        { commitmentId: commitment.id });
    }
    if (commitment.fallbackRequiresAcceptance && !evidenceId && source !== 'customer-confirmation') {
      throw new DomainError('CUSTOMER_ACCEPTANCE_REQUIRED', '迟交改约必须有客户确认（fallback-accepted）');
    }
    const dock = this.state.docks.get(dockId);
    if (!dock) throw new DomainError('UNKNOWN_DOCK', `未知交接窗口 ${dockId}`);

    const primary = [...this.state.arrangements.values()].find(a => a.orderId === orderId && a.kind === 'primary');
    const amendmentId = evidenceId ? `arr-${evidenceId}` : nextId('arr-fb', this.state.seq + 1);
    if (!this.state.arrangements.has(amendmentId)) {
      const amendment = {
        id: amendmentId,
        commitmentId: commitment.id,
        orderId,
        kind: 'fallback',
        dockId,
        window: [...dock.span],
        acceptedAt: at,
        preferredUntil: dock.span[1],
        fallbackUntil: commitment.fallbackUntil ?? dock.span[1],
        status: 'active',
        supersededBy: null,
        history: [{ at, action: 'customer-fallback-accepted', dockId, by }],
      };
      this.state.arrangements.set(amendmentId, amendment);
      if (primary && primary.status === 'active') {
        primary.status = 'superseded';
        primary.supersededBy = amendmentId;
        primary.history.push({ at, action: 'superseded-by-customer-amendment', amendmentId, preferredUntil: primary.preferredUntil });
      }
    }
    const reservation = this.reserveSlot({
      orderId, dockId, at, shift: dock.shift ?? null, by,
      evidenceId: evidenceId ?? `acc-${amendmentId}`, source,
    });
    return { amendment: this.arrangementView(this.state.arrangements.get(amendmentId)), reservation };
  }

  /** 仅提出后续时窗（a5 fallback-can-offer / 值班员提议），不产生安排、不占位置。 */
  offerFallback(input) {
    const { orderId, dockId, at = this.state.currentTime, by = 'duty-officer' } = input;
    const dock = this.state.docks.get(dockId);
    if (!dock) throw new DomainError('UNKNOWN_DOCK', `未知交接窗口 ${dockId}`);
    const offer = {
      id: nextId('offer', this.state.facts.offers.length + 1),
      orderId, dockId, span: [...dock.span], at, by,
      status: 'proposed', // 客户确认前只是提议
      createdAtSeq: this.state.seq + 1,
    };
    this.state.facts.offers.push({ ...offer, kind: 'fallback-can-offer', id: offer.id });
    return offer;
  }

  markWindowMissed({ orderId, at = this.state.currentTime, evidenceId = null }) {
    const outcome = this.#outcome(orderId);
    outcome.missedAt = at;
    outcome.missedEvidenceId = evidenceId;
    const primary = [...this.state.arrangements.values()].find(a => a.orderId === orderId && a.kind === 'primary' && a.status === 'active');
    if (primary) {
      primary.status = 'missed';
      primary.history.push({ at, action: 'preferred-window-missed', evidenceId });
    }
    return this.orderView(orderId);
  }

  addRefund({ orderId, at = this.state.currentTime, evidenceId = null, option = 'refund' }) {
    const id = evidenceId ?? nextId('ref', this.state.refunds.size + 1);
    const refund = { id, orderId, at, option, evidenceId };
    this.state.refunds.set(id, refund);
    const outcome = this.#outcome(orderId);
    outcome.refundAt = at;
    outcome.refundId = id;
    return refund;
  }

  changeShift({ fromShift = null, toShift, at = this.state.currentTime, by = null, evidenceId = null }) {
    if (!toShift) throw new DomainError('BAD_SHIFT', '必须给出接替班次 toShift');
    const shift = { id: evidenceId ?? nextId('shift', this.state.shifts.length + 1), from: fromShift, to: toShift, at, by };
    this.state.shifts.push(shift);
    this.state.currentShift = toShift;
    return shift;
  }

  #outcome(orderId) {
    let o = this.state.orderOutcomes.get(orderId);
    if (!o) { o = {}; this.state.orderOutcomes.set(orderId, o); }
    return o;
  }

  /** 下一次投放请求：分别回答线体可进与笼车/窗口可收，并记录决策快照。 */
  registerEntryRequest({ orderId = null, line, at = this.state.currentTime, evidenceId = null }) {
    if (!line || !this.state.lines.has(line)) {
      throw new DomainError('UNKNOWN_LINE', `未知输送线 ${line}`, { line });
    }
    const availability = this.intakeAvailability({ orderId, line, at });
    const req = {
      id: evidenceId ?? nextId('enreq', this.state.entryRequests.length + 1),
      orderId, line, at, response: availability,
    };
    this.state.entryRequests.push(req);
    return req;
  }

  // ---------------------------------------------------------------- 查询视图

  parcelView(pid) {
    const p = this.state.parcels.get(pid);
    if (!p) return null;
    const handovers = p.handoverIds.map(id => this.state.handovers.get(id)).filter(Boolean);
    return {
      id: p.id, orderId: p.orderId, status: p.status, location: p.location,
      custodian: p.custodian ?? null, readyGroup: p.readyGroup ?? null,
      pulses: p.pulses, handovers: handovers.map(h => ({ id: h.id, orderId: h.orderId, cageId: h.cageId, dockId: h.dockId, at: h.at, shift: h.shift })),
      roundIds: p.roundIds, trail: p.trail, history: p.history,
    };
  }

  acceptanceView(a) {
    return {
      id: a.id, orderId: a.orderId, dockId: a.dockId, cageId: a.cageId, span: a.span,
      shift: a.shift, acceptedAt: a.acceptedAt, acceptedBy: a.acceptedBy,
      status: a.status, handoverId: a.handoverId, future: Boolean(a.future), source: a.source,
    };
  }

  arrangementView(a) {
    return { ...a };
  }

  /** 线体输送能力（与笼车无关）：实际格口负载 + 未挂格的在线实物。 */
  lineAvailability(lineId, at = this.state.currentTime) {
    const def = this.state.lines.get(lineId);
    const cells = [...this.state.slotCells.values()].filter(c => c.line === lineId && c.status === 'occupied');
    const represented = new Set(cells.map(c => c.parcelId).filter(Boolean));
    const looseParcels = [...this.state.parcels.values()].filter(p =>
      p.location?.kind === 'line' && p.location.line === lineId &&
      !represented.has(p.id) && p.status !== PARCEL.HANDED);
    const entryQueue = [...this.state.parcels.values()].filter(p =>
      p.status === PARCEL.WAITING_ENTRY && p.location?.line === lineId);
    const cellUnits = cells.map(c => ({
      key: c.key, slot: c.slot, boot: c.boot, parcelId: c.parcelId,
      pulseCount: c.pulseCount, unknown: Boolean(c.unknown || !c.parcelId),
      evidenceIds: c.evidenceIds, routeAck: c.routeAck ?? null,
    }));
    const occupiedSlots = cellUnits.length + looseParcels.length;
    const capacitySlots = def?.slots ?? null;
    const freeSlots = capacitySlots == null ? null : Math.max(0, capacitySlots - occupiedSlots);
    return {
      lineId, exists: Boolean(def), merge: def?.merge ?? null,
      capacitySlots, occupiedSlots, freeSlots,
      canEnter: capacitySlots == null ? true : occupiedSlots < capacitySlots,
      cellUnits,
      looseParcels: looseParcels.map(p => ({ id: p.id, orderId: p.orderId, status: p.status, location: p.location })),
      entryQueue: entryQueue.map(p => ({ id: p.id, orderId: p.orderId, at: p.history.at ?? null })),
      asOf: at,
    };
  }

  /** 某个交接窗口/笼车此刻能否收某工单（与线体可进分开）。 */
  dockView(dockId, orderId = null, at = this.state.currentTime) {
    const d = this.state.docks.get(dockId);
    if (!d) return null;
    const acceptances = [...this.state.acceptances.values()].filter(a => a.dockId === dockId);
    const handovers = [...this.state.handovers.values()].filter(h => h.dockId === dockId);
    const spanOpen = inHalfOpen(d.span, at);
    const cages = d.cages.map(cid => {
      const c = this.state.cages.get(cid);
      const delivered = new Set();
      for (const h of this.state.handovers.values()) {
        if (h.cageId === cid) for (const pid of h.parcels) delivered.add(pid);
      }
      return {
        cageId: cid,
        accepts: c?.accepts ?? [],
        capacity: c?.capacity ?? null,
        acceptsOrder: orderId ? (c?.accepts.includes(orderId) ?? false) : null,
        deliveredPieces: delivered.size,
        remainingPieces: c?.capacity == null ? null : Math.max(0, c.capacity - delivered.size),
      };
    });
    const occupying = acceptances.filter(a => a.status !== ACCEPTANCE.CANCELLED);
    const blockers = [];
    if (orderId) {
      if (!spanOpen) blockers.push({ code: 'WINDOW_CLOSED', span: d.span, at });
      if (occupying.length >= d.uses) {
        blockers.push({
          code: 'DOCK_WINDOW_OCCUPIED', quota: d.uses,
          occupants: occupying.map(a => this.acceptanceView(a)),
        });
      }
      const cageOk = cages.some(c => c.acceptsOrder && (c.remainingPieces == null || c.remainingPieces > 0));
      if (!cageOk) blockers.push({ code: 'NO_COMPATIBLE_CAGE' });
    }
    return {
      dockId: d.id, span: [...d.span], shift: d.shift, quota: d.uses, at, spanOpen,
      acceptances: acceptances.map(a => this.acceptanceView(a)),
      handovers: handovers.map(h => h.id),
      cages, blockers,
      canReceiveOrder: orderId ? (spanOpen && occupying.length < d.uses && cages.some(c => c.acceptsOrder && (c.remainingPieces == null || c.remainingPieces > 0))) : null,
    };
  }

  /** 下一个投放口可用量：线体维度 + 交接维度分别给出。 */
  intakeAvailability({ orderId = null, line, at = this.state.currentTime }) {
    const lineView = this.lineAvailability(line, at);
    const docks = [...this.state.docks.keys()].map(did => this.dockView(did, orderId, at));
    const compliant = docks.filter(d => d.canReceiveOrder === true);
    return {
      at, orderId, line: lineView,
      docks,
      hasCompliantHandover: compliant.length > 0,
      compliantDocks: compliant.map(d => d.dockId),
      verdict: {
        feedLine: lineView.canEnter ? 'go' : 'line-full',
        handover: compliant.length ? 'available' : 'none-compliant',
      },
    };
  }

  /** 工单办理视图：已交/未交份额、计件依据、成组交接、承诺安排与结果。 */
  orderView(orderId) {
    const def = this.state.orders.get(orderId);
    if (!def) return null;
    const orderHandovers = [...this.state.handovers.values()]
      .filter(h => h.orderId === orderId)
      .sort((a, b) => (a.at ?? 0) - (b.at ?? 0));

    const deliveredMap = new Map(); // pid -> 首次有效交接证据
    for (const h of orderHandovers) {
      for (const pid of h.parcels) {
        if (!deliveredMap.has(pid)) deliveredMap.set(pid, { parcelId: pid, handoverId: h.id, at: h.at, dockId: h.dockId, cageId: h.cageId, shift: h.shift });
      }
    }
    const delivered = [...deliveredMap.keys()];
    const missing = def.parcels.filter(pid => !deliveredMap.has(pid));
    const groupHandover = orderHandovers.find(h => def.parcels.every(pid => h.parcels.includes(pid))) ?? null;
    const arrangements = [...this.state.arrangements.values()].filter(a => a.orderId === orderId);
    const acceptances = [...this.state.acceptances.values()].filter(a => a.orderId === orderId);
    const refunds = [...this.state.refunds.values()].filter(r => r.orderId === orderId);
    const outcome = this.state.orderOutcomes.get(orderId) ?? {};

    let status = 'new';
    if (delivered.length >= def.qty && def.parcels.every(p => deliveredMap.has(p))) status = 'completed';
    else if (refunds.length) status = 'refunded';
    else if (outcome.missedAt != null && !arrangements.some(a => a.kind === 'fallback' && a.status === 'active')) status = 'missed';
    else if (orderHandovers.length) status = 'partial';
    else if (this.state.facts.readyTogether.some(f => f.order === orderId)) status = 'ready';
    else if (def.parcels.every(pid => this.state.parcels.get(pid)?.status === PARCEL.REGISTERED)) status = 'new';
    else status = 'in-progress';

    // 结算：以“当前有效安排”的时窗内、独立笼车交接的去重实物件数为计费件数。
    const effectiveArrangement = arrangements.find(a => a.status === 'active') ?? arrangements.at(-1) ?? null;
    const settlement = this.#settlement(def, orderHandovers, effectiveArrangement);

    return {
      id: def.id, mustGroup: def.mustGroup, qty: def.qty, parcelIds: [...def.parcels],
      window: def.window ? [...def.window] : null,
      status,
      deliveredCount: delivered.length,
      missingCount: missing.length,
      delivered: [...deliveredMap.values()],
      missing,
      handovers: orderHandovers.map(h => ({ id: h.id, dockId: h.dockId, cageId: h.cageId, parcels: [...h.parcels], at: h.at, shift: h.shift, conflicts: h.conflicts })),
      groupHandover: groupHandover ? { id: groupHandover.id, at: groupHandover.at, dockId: groupHandover.dockId, cageId: groupHandover.cageId, shift: groupHandover.shift, parcels: [...groupHandover.parcels] } : null,
      groupSameShift: def.mustGroup ? Boolean(groupHandover && groupHandover.parcels.length === def.parcels.length) : null,
      arrangements: arrangements.map(a => this.arrangementView(a)),
      acceptances: acceptances.map(a => this.acceptanceView(a)),
      refunds,
      outcome,
      settlement,
    };
  }

  #settlement(def, handovers, arrangement) {
    // 计费窗：优先取有效安排的窗口；否则取订单服务窗。终点半开。
    const span = arrangement?.window ?? def.window ?? null;
    const valid = [];
    const excluded = [];
    const seenParcels = new Set();
    for (const h of handovers) {
      for (const pid of h.parcels) {
        if (seenParcels.has(pid)) {
          excluded.push({ parcelId: pid, handoverId: h.id, reason: 'duplicate-parcel-evidence' });
          continue;
        }
        seenParcels.add(pid);
        // 主安排以客户承诺的 preferredUntil 为终点（资料明确“客户窗口终点不包含在内”）；
        // 改约安排以新窗口 span 为界。统一按半开区间 [start,end) 判定。
        const promiseEnd = arrangement?.kind === 'primary' ? (arrangement.preferredUntil ?? span?.[1]) : span?.[1];
        const promiseStart = span?.[0];
        const inside = h.at == null ? true : (h.at >= (promiseStart ?? -Infinity) && h.at < (promiseEnd ?? Infinity));
        if (inside) {
          valid.push({ parcelId: pid, handoverId: h.id, at: h.at, dockId: h.dockId, cageId: h.cageId, shift: h.shift });
        } else {
          excluded.push({ parcelId: pid, handoverId: h.id, at: h.at, reason: 'outside-service-window', span });
        }
      }
    }
    return {
      window: span ? [...span] : null,
      basis: 'independent-cage-handover',
      chargeablePieces: valid.length,
      valid,
      excluded,
      note: '完成量/费用只按去重后的笼车交接有效件计；读头脉冲与闸门应答不计。',
    };
  }

  /** 值班员调整后总览：承诺占位、人工保管、成组未齐暂存、在途实物、通知。 */
  snapshot() {
    const orders = [...this.state.orders.keys()].map(id => this.orderView(id));
    const parcels = [...this.state.parcels.values()].map(p => this.parcelView(p.id));
    const lines = [...this.state.lines.keys()].map(id => this.lineAvailability(id));
    const docks = [...this.state.docks.keys()].map(id => this.dockView(id));
    const custody = parcels
      .filter(p => p.custodian || p.status === PARCEL.MANUAL_HELD)
      .map(p => ({ parcelId: p.id, orderId: p.orderId, holder: p.custodian?.holder ?? null, since: p.custodian?.since ?? null, location: p.location, roundIds: p.roundIds }));
    const staging = [];
    const now = this.state.currentTime;
    const READY_PHYSICAL = new Set([PARCEL.READY_DOCK, PARCEL.MANUAL_HELD, PARCEL.STAGED]);
    for (const o of orders) {
      if (!(o.mustGroup && o.status !== 'completed')) continue;
      const latestTogether = this.state.facts.readyTogether
        .filter(f => f.order === o.id)
        .sort((a, b) => (b.at ?? 0) - (a.at ?? 0))[0] ?? null;
      const allPhysicalReady = o.parcelIds.every(pid => READY_PHYSICAL.has(this.state.parcels.get(pid)?.status));
      const groupReady = Boolean(
        latestTogether && o.parcelIds.every(pid => latestTogether.parcels.includes(pid))
        || allPhysicalReady,
      );
      const activeAcc = o.acceptances.find(a => a.status === ACCEPTANCE.RESERVED)
        ?? o.acceptances.find(a => a.status === ACCEPTANCE.HANDED) ?? null;
      const windowOpenNow = activeAcc ? inHalfOpen(activeAcc.span, now) : false;
      const windowFuture = activeAcc ? now < activeAcc.span[0] : false;
      for (const pid of o.missing) {
        const p = this.state.parcels.get(pid);
        // 成组已齐备且当前窗口位置开放可交接 → 不是“只能暂存”，归入在途/就绪。
        if (groupReady && windowOpenNow && activeAcc?.status === ACCEPTANCE.RESERVED) continue;
        let reason;
        if (windowFuture) reason = 'awaiting-confirmed-fallback-window';
        else if (!groupReady) reason = 'group-not-complete-pieces-staged';
        else reason = 'awaiting-handover-position';
        staging.push({
          orderId: o.id, parcelId: pid, reason,
          groupReady,
          window: activeAcc ? activeAcc.span : (o.arrangements.find(a => a.status === 'active')?.window ?? o.window),
          reservedDock: activeAcc?.dockId ?? null,
          status: p?.status, custodian: p?.custodian?.holder ?? null, location: p?.location ?? null,
        });
      }
    }
    const inTransit = parcels.filter(p => [PARCEL.ON_LINE, PARCEL.WAITING_ENTRY, PARCEL.IN_RETURN, PARCEL.READY_DOCK, PARCEL.MANUAL_HELD].includes(p.status));
    return {
      now: this.state.currentTime,
      currentShift: this.state.currentShift ?? null,
      eventLog: this.state.events.map(e => ({ seq: e.seq, stream: e.stream, id: e.id ?? null, kind: e.kind ?? null, at: e.at ?? null })),
      counts: {
        events: this.state.events.length,
        orders: orders.length,
        parcels: parcels.length,
        handovers: this.state.handovers.size,
        acceptances: this.state.acceptances.size,
        notices: this.state.notices.length,
        ingestErrors: this.state.ingestErrors.length,
      },
      lines,
      docks,
      cages: [...this.state.cages.values()].map(c => ({ ...c })),
      orders,
      parcels,
      custody,
      staging,
      inTransit,
      handovers: [...this.state.handovers.values()].map(h => ({ ...h })),
      acceptances: [...this.state.acceptances.values()].map(a => this.acceptanceView(a)),
      arrangements: [...this.state.arrangements.values()].map(a => this.arrangementView(a)),
      commitments: [...this.state.commitments.values()].map(c => ({ ...c })),
      rounds: [...this.state.rounds.values()].map(r => ({ ...r })),
      lifts: [...this.state.lifts],
      notices: [...this.state.notices],
      entryRequests: [...this.state.entryRequests],
      shifts: [...this.state.shifts],
      facts: {
        available: [...this.state.facts.available],
        held: [...this.state.facts.held],
        readyTogether: [...this.state.facts.readyTogether],
        offers: [...this.state.facts.offers],
        exceptions: [...this.state.facts.exceptions],
      },
      slotCells: [...this.state.slotCells.values()].map(c => ({ ...c })),
      routeAcks: [...this.state.routeAcks],
      chuteEvents: [...this.state.chuteEvents],
      ingestErrors: [...this.state.ingestErrors],
    };
  }

  reset() {
    const notice = this.state.onNotice;
    this.state = new SortingOrderEngine({ onNotice: notice }).state;
  }
}
