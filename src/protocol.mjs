// 资料协议客户端：TCP + 逐行 UTF-8 JSON（与 tools/station.mjs 替身同协议）。
//   请求读页：{ op:'read', stream, cursor, size } -> { kind:'page', stream, next, end, records }
//   送入指令：{ op:'submit', id, data }         -> { kind:'receipt', id }
// 游标是流内从 0 开始的数组位置（不是业务时间）；一页读取不推进其他连接。
import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import { DomainError } from './domain.mjs';

export class StationClient {
  /**
   * @param {{host:string,port:number}} endpoint
   * @param {{timeoutMs?:number}} [options]
   */
  constructor(endpoint, { timeoutMs = 5000 } = {}) {
    this.endpoint = endpoint;
    this.timeoutMs = timeoutMs;
    this.socket = null;
    this.rl = null;
    this.#queue = Promise.resolve();
    this.#waiters = [];
    this.closed = false;
  }

  #queue;
  #waiters;

  connect() {
    return new Promise((resolve, reject) => {
      const socket = createConnection({ host: this.endpoint.host, port: this.endpoint.port });
      this.socket = socket;
      socket.setTimeout(this.timeoutMs);
      const onError = err => {
        if (!this.socket) return;
        reject(err);
      };
      socket.once('error', onError);
      socket.once('connect', () => {
        socket.removeListener('error', onError);
        socket.on('error', () => { /* 由 exchange 的超时/close 处理 */ });
        socket.setTimeout(0);
        this.rl = createInterface({ input: socket, crlfDelay: Infinity });
        this.rl.on('line', line => {
          const waiter = this.#waiters.shift();
          if (!waiter) return;
          let msg;
          try { msg = JSON.parse(line); } catch { waiter.reject(new DomainError('PROTOCOL_BAD_JSON', `站点回送非 JSON：${line.slice(0, 120)}`)); return; }
          waiter.resolve(msg);
        });
        socket.on('close', () => {
          for (const w of this.#waiters.splice(0)) w.reject(new DomainError('STATION_CLOSED', '站点连接关闭'));
        });
        resolve(this);
      });
    });
  }

  /** 串行化请求-应答，避免行协议配对错乱。 */
  #exchange(request) {
    const run = this.#queue.then(() => new Promise((resolve, reject) => {
      if (!this.socket || this.socket.destroyed) {
        reject(new DomainError('NOT_CONNECTED', '站点未连接'));
        return;
      }
      const timer = setTimeout(() => {
        this.#waiters.splice(this.#waiters.indexOf(waiter), 1);
        reject(new DomainError('PROTOCOL_TIMEOUT', `站点应答超时：${request.op} ${request.stream ?? request.id ?? ''}`));
      }, this.timeoutMs);
      const waiter = {
        resolve: msg => { clearTimeout(timer); resolve(msg); },
        reject: err => { clearTimeout(timer); reject(err); },
      };
      this.#waiters.push(waiter);
      this.socket.write(JSON.stringify(request) + '\n', err => {
        if (err) {
          clearTimeout(timer);
          const i = this.#waiters.indexOf(waiter);
          if (i >= 0) this.#waiters.splice(i, 1);
          reject(err);
        }
      });
    }));
    this.#queue = run.catch(() => {});
    return run;
  }

  async readPage(stream, cursor = 0, size = 100) {
    const page = await this.#exchange({ op: 'read', stream, cursor, size });
    if (page.error) throw new DomainError('READ_REJECTED', page.error, { stream, cursor });
    if (page.kind !== 'page') throw new DomainError('BAD_PAGE', '期望 kind=page', { got: page.kind });
    return page;
  }

  /** 从 cursor 起翻完整个流；onPage 可用于逐页处理。 */
  async readAll(stream, { cursor = 0, size = 100, onPage = null } = {}) {
    const records = [];
    let cur = cursor;
    for (;;) {
      const page = await this.readPage(stream, cur, size);
      records.push(...page.records);
      if (onPage) await onPage(page);
      cur = page.next;
      if (page.end) break;
    }
    return records;
  }

  async submit(id, data) {
    const receipt = await this.#exchange({ op: 'submit', id, data });
    if (receipt.kind !== 'receipt' || receipt.id !== id) {
      throw new DomainError('BAD_RECEIPT', '提交回执不匹配', { receipt, id });
    }
    return receipt;
  }

  close() {
    this.closed = true;
    try { this.rl?.close(); } catch { /* noop */ }
    try { this.socket?.destroy(); } catch { /* noop */ }
  }
}

// 便于测试与网关做“一次连接读一页”的轻量调用。
export async function withStationClient(endpoint, fn, options) {
  const client = new StationClient(endpoint, options);
  await client.connect();
  try {
    return await fn(client);
  } finally {
    client.close();
  }
}
