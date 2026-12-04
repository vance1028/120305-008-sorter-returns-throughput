// 独立设备接入服务（Device Access Gateway）。
//
// 职责：以资料协议客户端身份连接一个或多个本地合成终端（tools/station.mjs 或拆分后的
// 三通道终端），按流分页读取来件；维护每条 (station,stream) 的游标与检查点，
// 断连重连后从已提交游标续读；按 stream#id 去重；把规范化前的原始资料交给办理引擎
// （进程内 engine）或通过 HTTP POST /api/events 转发给分拣单办理服务。
//
// 三个输入来源在配置中显式区分通道：readheads（读头）/ line（分拣线）/ team（班组）。
import { writeFile, readFile, mkdir } from 'node:fs/promises';
import { dirname } from 'node:path';
import { StationClient } from './protocol.mjs';

const sleep = ms => new Promise(r => setTimeout(r, ms));

export class MemoryCheckpoint {
  constructor() { this.map = new Map(); }
  async get(key) { return this.map.get(key) ?? 0; }
  async set(key, cursor) { this.map.set(key, cursor); }
  dump() { return Object.fromEntries(this.map); }
}

export class FileCheckpoint {
  #loaded;
  constructor(file) { this.file = file; this.map = new Map(); this.#loaded = this.#load(); }
  async #load() {
    try {
      const raw = await readFile(this.file, 'utf8');
      this.map = new Map(Object.entries(JSON.parse(raw)).map(([k, v]) => [k, Number(v)]));
    } catch { /* 首次运行无检查点 */ }
  }
  async get(key) { await this.#loaded; return this.map.get(key) ?? 0; }
  async set(key, cursor) {
    this.map.set(key, cursor);
    await this.#flush();
  }
  async #flush() {
    try {
      await mkdir(dirname(this.file), { recursive: true });
      await writeFile(this.file, JSON.stringify(Object.fromEntries(this.map), null, 2) + '\n');
    } catch { /* 检查点落盘失败不阻断接入 */ }
  }
  dump() { return Object.fromEntries(this.map); }
}

export class DeviceGateway {
  /**
   * @param {object} opts
   * @param {Array<{name:string,host:string,port:number,channel?:'readheads'|'line'|'team'|string,streams:string[]}>} opts.stations
   * @param {import('./engine.mjs').SortingOrderEngine|null} [opts.engine] 进程内办理引擎
   * @param {string|null} [opts.apiUrl] 办理服务 HTTP 基址（与 engine 二选一/可同时）
   * @param {object} [opts.checkpoint] 检查点存储
   * @param {number} [opts.reconnectMs]
   * @param {number} [opts.pageSize]
   * @param {Function} [opts.onRecord] 每条记录回调 (record, meta)
   * @param {Function} [opts.logger]
   */
  constructor(opts) {
    this.config = opts;
    this.stations = opts.stations ?? [];
    this.engine = opts.engine ?? null;
    this.apiUrl = opts.apiUrl ?? null;
    this.checkpoint = opts.checkpoint ?? new MemoryCheckpoint();
    this.reconnectMs = opts.reconnectMs ?? 150;
    this.pageSize = opts.pageSize ?? 100;
    this.onRecord = opts.onRecord ?? null;
    this.log = opts.logger ?? (() => {});
    this.stats = {
      startedAt: null,
      records: 0,
      pages: 0,
      duplicates: 0,
      errors: 0,
      cursors: {},
      stationState: {},
    };
    this.#catchUp = [];
    this.#stopping = false;
    this.#clients = new Set();
  }

  #catchUp;
  #stopping;
  #clients;

  async start() {
    this.stats.startedAt = Date.now();
    await Promise.all(this.stations.map(cfg => this.#runStationForever(cfg)));
  }

  /** 初始回填（读到各流 end）完成后 resolve；测试/演示用。 */
  async whenCaughtUp(timeoutMs = 10000) {
    const tasks = this.#catchUp.slice();
    if (!tasks.length) return;
    await Promise.race([
      Promise.allSettled(tasks),
      sleep(timeoutMs).then(() => { throw new Error('网关回填超时'); }),
    ]);
  }

  async stop() {
    this.#stopping = true;
    for (const c of this.#clients) c.close();
  }

  async #runStationForever(cfg) {
    while (!this.#stopping) {
      const client = new StationClient({ host: cfg.host ?? '127.0.0.1', port: cfg.port }, { timeoutMs: 4000 });
      this.#clients.add(client);
      try {
        await client.connect();
        this.stats.stationState[cfg.name] = 'connected';
        const consume = this.#consumeStation(cfg, client);
        this.#catchUp.push(consume);
        await consume;
        this.stats.stationState[cfg.name] = 'caught-up';
        return; // 静态合成终端：读完即回填完成；真实部署可在此挂轮询/长连接推送
      } catch (err) {
        this.stats.errors += 1;
        this.stats.stationState[cfg.name] = `error:${err.code ?? err.message}`;
        this.log(`[gateway:${cfg.name}] 连接/读取失败，${this.reconnectMs}ms 后按游标重连：${err.message}`);
        await sleep(this.reconnectMs);
      } finally {
        this.#clients.delete(client);
        client.close();
      }
    }
  }

  async #consumeStation(cfg, client) {
    for (const stream of cfg.streams) {
      const ck = `${cfg.name}:${stream}`;
      let cursor = await this.checkpoint.get(ck);
      for (;;) {
        const page = await client.readPage(stream, cursor, this.pageSize);
        this.stats.pages += 1;
        for (const record of page.records) {
          await this.#deliver(cfg, stream, record);
          this.stats.records += 1;
        }
        cursor = page.next;
        this.stats.cursors[ck] = cursor;
        await this.checkpoint.set(ck, cursor); // 页处理完才提交游标（至少一次 + 去重）
        if (page.end) break;
      }
    }
  }

  async #deliver(cfg, stream, record) {
    const meta = { station: cfg.name, channel: cfg.channel ?? cfg.name, stream };
    if (this.onRecord) await this.onRecord(record, meta);
    if (this.engine) {
      const r = this.engine.applyRaw(record, { stream });
      if (r?.duplicate) this.stats.duplicates += 1;
    }
    if (this.apiUrl) {
      const res = await fetch(`${this.apiUrl.replace(/\/$/, '')}/api/events`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ stream, record }),
      });
      if (!res.ok) {
        const text = await res.text().catch(() => '');
        throw new Error(`转发办理服务失败 ${res.status}: ${text.slice(0, 200)}`);
      }
    }
  }

  /** 把领域通知（如 cell-cleared）以 submit 指令发给另一处终端留痕/联动。 */
  async publishNoticeToPeers(notice, peers = []) {
    const results = [];
    for (const peer of peers) {
      const client = new StationClient({ host: peer.host, port: peer.port });
      try {
        await client.connect();
        const receipt = await client.submit(`notice-${notice.id}`, { kind: notice.kind, ...notice });
        results.push({ peer: peer.name ?? `${peer.host}:${peer.port}`, receipt });
      } finally {
        client.close();
      }
    }
    return results;
  }
}

/** 从配置文件启动独立接入服务的 CLI 入口。 */
export async function runGatewayCli(argv = process.argv.slice(2)) {
  const configArgIndex = argv.indexOf('--config');
  const configFile = configArgIndex >= 0 ? argv[configArgIndex + 1] : null;
  if (!configFile) throw new Error('用法：node src/device-access.mjs --config gateway.config.json');
  const config = JSON.parse(await readFile(configFile, 'utf8'));
  const checkpoint = config.checkpointFile ? new FileCheckpoint(config.checkpointFile) : new MemoryCheckpoint();
  const gateway = new DeviceGateway({
    stations: config.stations,
    apiUrl: config.apiUrl ?? null,
    checkpoint,
    reconnectMs: config.reconnectMs ?? 1000,
    logger: msg => console.log(msg),
  });
  const shutdown = async () => { await gateway.stop(); process.exit(0); };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  await gateway.start();
  console.log(JSON.stringify({ ok: true, records: gateway.stats.records, cursors: gateway.stats.cursors }));
}
