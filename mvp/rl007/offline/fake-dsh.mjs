#!/usr/bin/env node
// OFFLINE CONTROLLER TEST FIXTURE — NOT DeepSeek Harness.
//
// This executable exists only so the real RL-007 controller can be exercised
// without starting a real DSH or a model. It mimics the command-line shape,
// reads the real temporary MCP overlay, connects to the real local Proxy as a
// local MCP client, emits DSH-shaped JSON events, and waits. It never makes a
// decision and never sends a task. Its install package version is
// 0.0.0-offline-fake so it cannot be mistaken for a real DSH build.

import { appendFileSync, mkdirSync, readFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

const args = process.argv.slice(2);
const patchIndex = args.indexOf('--patch');
if (patchIndex < 0 || !args[patchIndex + 1]) {
  console.error('offline fake DSH requires --patch <overlay>');
  process.exit(2);
}
const overlayPath = args[patchIndex + 1];
const live = path.dirname(overlayPath);
const overlay = readFileSync(overlayPath, 'utf8');
const logDir = path.join(live, 'observed');
mkdirSync(logDir, { recursive: true });
const logPath = path.join(logDir, 'fake-dsh.jsonl');
const log = (event) => {
  appendFileSync(
    logPath,
    `${JSON.stringify({
      at: new Date().toISOString(),
      atEpoch: Date.now(),
      pid: process.pid,
      kind: 'offline-fake-dsh-not-real',
      ...event,
    })}\n`
  );
};
function overlayValue(key) {
  const match = overlay.match(new RegExp(`^\\s*${key}: (.+)$`, 'm'));
  if (!match) throw new Error(`offline fake DSH could not read ${key} from overlay`);
  return JSON.parse(match[1].trim());
}
function proxyArg() {
  const match = overlay.match(/^\s*- (".*proxy\.mjs")\s*$/m);
  if (!match) throw new Error('offline fake DSH could not read the Relay Proxy path');
  return JSON.parse(match[1]);
}
const dshEnvKeys = Object.keys(process.env)
  .filter((key) => key.startsWith('DSH_'))
  .sort();

log({
  event: 'started',
  argv: args,
  env: {
    dshEnvKeys,
    DSH_HOME: process.env.DSH_HOME ?? null,
    electronRunAsNode: process.env.ELECTRON_RUN_AS_NODE ?? null,
    hasDeepseekApiKey: Object.hasOwn(process.env, 'DEEPSEEK_API_KEY'),
    hasDeepseekBaseUrl: Object.hasOwn(process.env, 'DEEPSEEK_BASE_URL'),
    cwd: process.cwd(),
  },
  overlay: {
    path: overlayPath,
    proxy: proxyArg(),
    board: overlayValue('cwd'),
    relayRunDir: overlayValue('RELAY_RUN_DIR'),
    relayRuntimeDir: overlayValue('RELAY_RUNTIME_DIR'),
    relayInboxDir: overlayValue('RELAY_INBOX_DIR'),
    relayRecipient: overlayValue('RELAY_RECIPIENT'),
    relayMaxWaitMs: overlayValue('RELAY_MAX_WAIT_MS'),
    relayMaxReceiveCalls: overlayValue('RELAY_MAX_RECEIVE_CALLS'),
  },
});

try {
  let prompt = '';
  process.stdin.setEncoding('utf8');
  for await (const chunk of process.stdin) prompt += chunk;
  log({
    event: 'prompt_received',
    count: 1,
    chars: prompt.length,
    sha256: createHash('sha256').update(prompt).digest('hex'),
    protocolVersionMentioned: prompt.includes('rl007-protocol-v1'),
  });

  process.stdout.write(
    `${JSON.stringify({
      type: 'session',
      sessionId: 'offline-fake-dsh-session-001',
      cwd: overlayValue('cwd'),
    })}\n`
  );
  process.stdout.write(
    `${JSON.stringify({ type: 'status', phase: 'turn_start', turn: 1 })}\n`
  );
  process.stdout.write(
    `${JSON.stringify({
      type: 'tool_call',
      callId: 'offline-fake-call-1',
      tool: 'mcp__relay__receive',
      input: {},
    })}\n`
  );

  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [proxyArg()],
    cwd: overlayValue('cwd'),
    env: {
      ...process.env,
      RELAY_RUN_DIR: overlayValue('RELAY_RUN_DIR'),
      RELAY_RUNTIME_DIR: overlayValue('RELAY_RUNTIME_DIR'),
      RELAY_INBOX_DIR: overlayValue('RELAY_INBOX_DIR'),
      RELAY_RECIPIENT: overlayValue('RELAY_RECIPIENT'),
      RELAY_MAX_WAIT_MS: overlayValue('RELAY_MAX_WAIT_MS'),
      RELAY_MAX_RECEIVE_CALLS: overlayValue('RELAY_MAX_RECEIVE_CALLS'),
    },
    stderr: 'ignore',
  });
  const client = new Client({
    name: 'rl007-offline-fake-dsh-controller-fixture',
    version: '0.1.0',
  });
  await client.connect(transport);
  log({ event: 'relay_connected' });
  const result = await client.callTool({ name: 'receive', arguments: {} });
  log({
    event: 'receive_returned',
    isError: result?.isError === true,
  });
  // A real headless DSH would continue its turn. This fixture intentionally
  // makes no further moves; the controller's time-limit stop ends it.
  await new Promise(() => {});
} catch (error) {
  log({
    event: 'fake_dsh_error',
    message: String(error?.message ?? error).slice(0, 500),
  });
  process.exitCode = 1;
}
