// 领域基础工具：时间窗、错误、稳定键。
// 所有时间均为资料中的抽象业务时钟（整数单位），不是墙上时钟。

/** 客户窗口终点不包含在内：[start, end)。 */
export function inHalfOpen(span, at) {
  return Array.isArray(span) && Number.isFinite(at) &&
    at >= span[0] && at < span[1];
}

/** 闭区间判定仅用于需要显式说明的地方（本项目业务窗口一律半开）。 */
export function inClosed(span, at) {
  return Array.isArray(span) && Number.isFinite(at) &&
    at >= span[0] && at <= span[1];
}

export class DomainError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'DomainError';
    this.code = code;
    this.details = details;
  }
}

export const PARCEL = Object.freeze({
  REGISTERED: 'registered',          // 订单已声明、尚未有设备来件
  WAITING_ENTRY: 'waiting-entry',   // 在主线入口等位（en2）
  ON_LINE: 'on-line',               // 已真实入线、在输送能力内
  IN_RETURN: 'in-return',           // 进入回流带/回流格
  READY_DOCK: 'ready-at-dock',      // 已到交接点准备位（ready-for-dock，非交接）
  MANUAL_HELD: 'manual-held',       // 被班组人工捞起并保管
  STAGED: 'staged',                 // 成组未齐/等后续窗口，暂存
  HANDED: 'handed',                 // 有独立笼车交接证据
});

export const ACCEPTANCE = Object.freeze({
  RESERVED: 'reserved',   // accepted-slot / 改约接受，已占交接位置
  HANDED: 'handed',       // 该位置已发生笼车交接
  CANCELLED: 'cancelled',
});

export function cellKey(line, slot, boot) {
  return `${line}#${slot}#${boot ?? 'noboot'}`;
}

/** 把格口/循环引用写成现场可读的中文描述，用于“另一处”可知的清格通知。 */
export function describeCell(ref) {
  if (!ref) return '未知格口';
  const lineName = { main: '主线', loop: '回流线', aux: '独立线' }[ref.line] ?? ref.line ?? '未知线';
  const boot = ref.boot == null ? '未知循环' : `循环 boot=${ref.boot}`;
  return `${lineName}第 ${ref.slot ?? '?'} 格（${boot}）`;
}

export function nextId(prefix, seq) {
  return `${prefix}-${String(seq).padStart(4, '0')}`;
}
