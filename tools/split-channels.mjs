#!/usr/bin/env node
// 把 inputs.json 拆成读头/分拣线/班组三个可分别启动的终端资料文件。
//   node tools/split-channels.mjs inputs.json [outDir]
// 输出：<outDir>/readheads.json、line.json、team.json，每个文件都是 station.mjs 可服务的资料对象。
import { readFile, writeFile, mkdir } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { splitChannels } from '../src/fixture-select.mjs';

export async function splitToFiles(inputFile, outDir) {
  const input = JSON.parse(await readFile(inputFile, 'utf8'));
  const channels = splitChannels(input);
  await mkdir(outDir, { recursive: true });
  const written = {};
  for (const [name, data] of Object.entries(channels)) {
    const file = `${outDir}/${name}.json`;
    await writeFile(file, JSON.stringify(data, null, 2) + '\n');
    written[name] = { file, streams: Object.fromEntries(Object.entries(data).map(([k, v]) => [k, v.length])) };
  }
  return written;
}

async function main() {
  const [inputFile, outDir = '.tmp/channels'] = process.argv.slice(2);
  if (!inputFile) throw new Error('用法：node tools/split-channels.mjs <inputs.json> [outDir]');
  const written = await splitToFiles(inputFile, outDir);
  console.log(JSON.stringify({ ok: true, outDir, channels: written }, null, 2));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(err => { console.error(err.message); process.exitCode = 1; });
}
