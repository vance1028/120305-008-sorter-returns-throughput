import { createServer } from 'node:net';
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { pathToFileURL } from 'node:url';

export function openStation(input, received) {
  return createServer(socket => {
    const inputLines = createInterface({ input: socket, crlfDelay: Infinity });
    const send = value => socket.write(JSON.stringify(value) + '\n');
    socket.on('error', () => inputLines.close());
    inputLines.on('line', line => {
      let request;
      try {
        request = JSON.parse(line);
      } catch {
        send({ error: '报文不是 JSON' });
        return;
      }
      if (!request || typeof request !== 'object' || Array.isArray(request)) {
        send({ error: '报文必须是对象' });
        return;
      }
      const { op, stream, cursor, size, id, data } = request;
      if (op === 'submit' && typeof id === 'string' && id.length && Object.hasOwn(request, 'data')) {
        received({ id, data });
        send({ kind: 'receipt', id });
        return;
      }
      const events = typeof stream === 'string' && Object.hasOwn(input, stream) && input[stream];
      if (op !== 'read' || !Array.isArray(events) || !Number.isSafeInteger(cursor) ||
          cursor < 0 || cursor > events.length || !Number.isInteger(size) || size < 1 || size > 100) {
        send({ error: '数据流、游标或页大小无效' });
        return;
      }
      const next = Math.min(cursor + size, events.length);
      send({ kind: 'page', stream, next, end: next === events.length, records: events.slice(cursor, next) });
    });
  });
}

async function main() {
  const [file, rawPort = '0'] = process.argv.slice(2);
  const port = Number(rawPort);
  if (!file || !Number.isInteger(port) || port < 0 || port > 65535) throw new Error('须提供资料文件及有效本地端口');
  const source = JSON.parse(await readFile(file, 'utf8'));
  const station = openStation(source, packet => console.log(JSON.stringify({ packet })));
  station.on('error', error => {
    console.error(error.message);
    process.exitCode = 1;
  });
  station.listen(port, '127.0.0.1', () => console.log(JSON.stringify({ port: station.address().port })));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => {
    console.error(error.message);
    process.exitCode = 1;
  });
}

