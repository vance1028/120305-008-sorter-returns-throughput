import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const fixture = fileURLToPath(new URL('../inputs.json', import.meta.url));
const program = fileURLToPath(new URL('../tools/station.mjs', import.meta.url));
const input = JSON.parse(await readFile(fixture, 'utf8'));
const stream = "sorter";

test('现场资料可以表达相互制约的来件', () => {
  assert.ok(input.sorter.some((x,i)=>i>0&&x.boot!==input.sorter[i-1].boot&&x.slot===input.sorter[i-1].slot&&x.at<input.sorter[i-1].at));
  assert.ok(input.chutes.some(x=>x.kind==='docked'&&input.orders.some(o=>o.id===x.order&&x.idIn.length<o.qty)));
});

test('站点进程回送原始数据，重连后可按已读位置接续', { timeout: 5000 }, async t => {
  const child = spawn(process.execPath, [program, fixture], { stdio: ['ignore', 'pipe', 'inherit'] });
  const exited = once(child, 'exit');
  t.after(async () => {
    child.kill();
    await exited;
  });
  const logs = createInterface({ input: child.stdout });
  const first = await Promise.race([once(logs, 'line'), exited.then(() => { throw new Error('站点无法启动'); })]);
  const { port } = JSON.parse(first[0]);

  async function exchange(request) {
    const peer = createConnection({ host: '127.0.0.1', port });
    peer.setTimeout(2000, () => peer.destroy(new Error('站点未应答')));
    const lines = createInterface({ input: peer });
    peer.on('error', () => {});
    try {
      const answer = Promise.race([once(lines, 'line'), once(peer, 'close').then(() => { throw new Error('收讫前断开'); })]);
      peer.write(JSON.stringify(request) + '\n');
      return JSON.parse((await answer)[0]);
    } finally {
      lines.close();
      peer.destroy();
    }
  }

  const initial = { op: 'read', stream, cursor: 0, size: 1 };
  const firstPage = await exchange(initial);
  assert.deepEqual(firstPage, { kind: 'page', stream, next: 1, end: false, records: [input[stream][0]] });
  assert.deepEqual(await exchange(initial), firstPage);
  const last = await exchange({ ...initial, cursor: firstPage.next, size: 100 });
  assert.equal(last.end, true);
  assert.deepEqual(last.records, input[stream].slice(1));
  const logged = once(logs, 'line');
  const command = { id: 'local-13', data: { kind: 'observe' } };
  assert.deepEqual(await exchange({ op: 'submit', ...command }), { kind: 'receipt', id: command.id });
  assert.deepEqual(JSON.parse((await logged)[0]), { packet: command });
  assert.match((await exchange({ ...initial, cursor: 4000 })).error, /游标/);
});

