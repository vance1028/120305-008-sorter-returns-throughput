#!/usr/bin/env node
// 分拣单办理服务标准入口（HTTP + 值班控制台）：
//   node src/order-service.mjs [--port 3210] [--host 127.0.0.1] [--seed inputs.json]
import { runOrderServiceCli } from './http-server.mjs';

runOrderServiceCli().catch(err => {
  console.error('[order-service]', err.message);
  process.exitCode = 1;
});
