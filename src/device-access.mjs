#!/usr/bin/env node
// 独立设备接入服务入口：
//   node src/device-access.mjs --config gateway.config.json
// 配置示例见 docs/PROTOCOL.md。
import { runGatewayCli } from './gateway.mjs';

runGatewayCli().catch(err => {
  console.error('[device-access]', err.message);
  process.exitCode = 1;
});
