// 分拣单办理服务：面向值班员/班组的 HTTP+JSON API，并托管中文值班控制台。
// 设备侧来件既可由独立设备接入网关 POST /api/events 转发，也可由本服务直接摄入。
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { SortingOrderEngine } from './engine.mjs';
import { analyzeDecision } from './allocator.mjs';
import { preDecisionEvents } from './fixture-select.mjs';
import { DomainError } from './domain.mjs';

const CONSOLE_FILE = fileURLToPath(new URL('../public/console.html', import.meta.url));

function sendJson(res, status, value) {
  const body = JSON.stringify(value, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'access-control-allow-origin': '*',
    'access-control-allow-methods': 'GET,POST,OPTIONS',
    'access-control-allow-headers': 'content-type',
  });
  res.end(body);
}

function readBody(req, limitBytes = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', chunk => {
      size += chunk.length;
      if (size > limitBytes) {
        reject(new DomainError('BODY_TOO_LARGE', '请求体超过 2MB'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try { resolve(JSON.parse(Buffer.concat(chunks).toString('utf8'))); }
      catch { reject(new DomainError('BAD_JSON', '请求体不是合法 JSON')); }
    });
    req.on('error', reject);
  });
}

export function createOrderService({ engine = new SortingOrderEngine(), seedFile = null, onNotice = null } = {}) {
  if (onNotice) engine.state.onNotice = onNotice;
  let seedInput = null;

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url || '/', 'http://127.0.0.1');
    const path = url.pathname;
    try {
      if (req.method === 'OPTIONS') {
        res.writeHead(204, {
          'access-control-allow-origin': '*',
          'access-control-allow-methods': 'GET,POST,OPTIONS',
          'access-control-allow-headers': 'content-type',
        });
        return res.end();
      }

      // 控制台静态页
      if (req.method === 'GET' && (path === '/' || path === '/index.html' || path === '/console')) {
        const html = await readFile(CONSOLE_FILE, 'utf8');
        res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'content-length': Buffer.byteLength(html) });
        return res.end(html);
      }

      if (!path.startsWith('/api/')) {
        res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
        return res.end('not found');
      }

      if (req.method === 'GET' && path === '/api/health') {
        return sendJson(res, 200, { ok: true, service: 'sorting-order-service', now: engine.state.currentTime });
      }

      if (req.method === 'GET' && path === '/api/state') {
        return sendJson(res, 200, engine.snapshot());
      }

      if (req.method === 'GET' && path === '/api/decision') {
        const at = Number(url.searchParams.get('at') ?? engine.state.currentTime);
        return sendJson(res, 200, analyzeDecision(engine, Number.isFinite(at) ? at : engine.state.currentTime));
      }

      if (req.method === 'GET' && path === '/api/capacity') {
        const line = url.searchParams.get('line');
        const order = url.searchParams.get('order') || null;
        const atRaw = url.searchParams.get('at');
        const at = atRaw == null ? engine.state.currentTime : Number(atRaw);
        if (!line) throw new DomainError('BAD_QUERY', '必须提供 line');
        return sendJson(res, 200, engine.intakeAvailability({ orderId: order, line, at: Number.isFinite(at) ? at : engine.state.currentTime }));
      }

      if (req.method === 'GET' && path === '/api/orders') {
        return sendJson(res, 200, { orders: [...engine.state.orders.keys()].map(id => engine.orderView(id)) });
      }

      const orderMatch = path.match(/^\/api\/orders\/([^/]+)$/);
      if (req.method === 'GET' && orderMatch) {
        const view = engine.orderView(decodeURIComponent(orderMatch[1]));
        if (!view) throw new DomainError('UNKNOWN_ORDER', `未知工单 ${orderMatch[1]}`);
        return sendJson(res, 200, view);
      }

      const parcelMatch = path.match(/^\/api\/parcels\/([^/]+)$/);
      if (req.method === 'GET' && parcelMatch) {
        const view = engine.parcelView(decodeURIComponent(parcelMatch[1]));
        if (!view) throw new DomainError('UNKNOWN_PARCEL', `未知实物 ${parcelMatch[1]}`);
        return sendJson(res, 200, view);
      }

      if (req.method === 'GET' && path === '/api/notices') {
        return sendJson(res, 200, { notices: [...engine.state.notices] });
      }

      if (req.method === 'GET' && path === '/api/event-log') {
        return sendJson(res, 200, { eventLog: engine.snapshot().eventLog });
      }

      if (req.method !== 'POST') {
        throw new DomainError('METHOD_NOT_ALLOWED', '该路径仅支持 POST');
      }
      const body = await readBody(req);

      switch (path) {
        case '/api/events': {
          // 网关/三通道来件入口：{stream, record} 或 {events:[{stream,record}]}
          const items = Array.isArray(body.events)
            ? body.events
            : (body.record ? [{ stream: body.stream, record: body.record }]
              : (body.kind ? [{ stream: body.stream ?? 'replay-after', record: body }] : null));
          if (!items) throw new DomainError('BAD_EVENTS', '需要 {stream,record}、{events:[...]} 或一条带 kind 的资料');
          const results = [];
          for (const item of items) results.push(engine.applyRaw(item.record, { stream: item.stream }));
          return sendJson(res, 200, { ok: true, results, ingestErrors: engine.state.ingestErrors });
        }

        case '/api/orders': {
          if (!body.id) throw new DomainError('BAD_ORDER', '新订单必须提供 id');
          const record = {
            id: body.id,
            mustGroup: Boolean(body.mustGroup),
            parcels: body.parcels ?? [],
            window: body.window ?? null,
            qty: body.qty ?? (body.parcels?.length ?? 0),
          };
          engine.applyRaw(record, { stream: 'orders' });
          if (body.commitment) {
            engine.applyRaw({ id: body.commitment.id ?? `cm-${body.id}`, order: body.id, acceptedAt: body.commitment.acceptedAt ?? engine.state.currentTime, ...body.commitment }, { stream: 'commitments' });
          }
          return sendJson(res, 201, { ok: true, order: engine.orderView(body.id) });
        }

        case '/api/manual-lift':
          return sendJson(res, 200, { ok: true, result: engine.registerManualLift(body) });

        case '/api/reservations':
          return sendJson(res, 200, { ok: true, result: engine.reserveSlot(body) });

        case '/api/fallback/offer':
          return sendJson(res, 200, { ok: true, offer: engine.offerFallback(body) });

        case '/api/fallback/accept':
          return sendJson(res, 200, { ok: true, result: engine.acceptFallback(body) });

        case '/api/handovers':
          return sendJson(res, 201, { ok: true, handover: engine.registerHandover(body) });

        case '/api/shift-change':
          return sendJson(res, 200, { ok: true, shift: engine.changeShift(body) });

        case '/api/entry-request':
          return sendJson(res, 200, { ok: true, request: engine.registerEntryRequest(body) });

        case '/api/reset':
          engine.reset();
          return sendJson(res, 200, { ok: true, reset: true });

        case '/api/reseed': {
          if (!seedFile) throw new DomainError('NO_SEED', '本服务启动时未提供 --seed 资料文件');
          engine.reset();
          seedInput = seedInput ?? JSON.parse(await readFile(seedFile, 'utf8'));
          for (const item of preDecisionEvents(seedInput)) engine.applyRaw(item.record, { stream: item.stream });
          return sendJson(res, 200, { ok: true, reseeded: true, snapshot: engine.snapshot() });
        }

        default:
          throw new DomainError('UNKNOWN_API', `未知 API：${path}`);
      }
    } catch (err) {
      if (err instanceof DomainError) {
        const status = ['BAD_JSON', 'BAD_QUERY', 'BAD_ORDER', 'BAD_HANDOVER', 'BAD_LIFT', 'BAD_SHIFT', 'BAD_RECORD', 'BAD_EVENTS', 'BODY_TOO_LARGE', 'METHOD_NOT_ALLOWED'].includes(err.code) ? 400 : 409;
        return sendJson(res, status, { error: err.message, code: err.code, details: err.details ?? {} });
      }
      console.error('[order-service]', err);
      return sendJson(res, 500, { error: err.message || '内部错误', code: 'INTERNAL' });
    }
  });

  return {
    server,
    engine,
    listen(port = 0, host = '127.0.0.1') {
      return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(port, host, () => {
          const address = server.address();
          resolve({ port: address.port, host: address.address, baseUrl: `http://${host}:${address.port}` });
        });
      });
    },
    close() {
      return new Promise(resolve => server.close(() => resolve()));
    },
    async seedFromFile(file) {
      seedFile = file;
      seedInput = JSON.parse(await readFile(file, 'utf8'));
      for (const item of preDecisionEvents(seedInput)) engine.applyRaw(item.record, { stream: item.stream });
      return engine.snapshot();
    },
  };
}

export async function runOrderServiceCli(argv = process.argv.slice(2)) {
  const getArg = name => {
    const i = argv.indexOf(name);
    return i >= 0 ? argv[i + 1] : null;
  };
  const port = Number(getArg('--port') ?? 0);
  const host = getArg('--host') ?? '127.0.0.1';
  const seed = getArg('--seed');
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error('端口无效');
  const service = createOrderService();
  if (seed) await service.seedFromFile(seed);
  const info = await service.listen(port, host);
  console.log(JSON.stringify({ port: info.port, url: info.baseUrl, seed: seed ?? null }));
  const shutdown = async () => { await service.close(); process.exit(0); };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  return service;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  runOrderServiceCli().catch(err => { console.error(err.message); process.exitCode = 1; });
}
