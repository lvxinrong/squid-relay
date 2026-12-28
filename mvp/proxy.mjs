#!/usr/bin/env node
// RL-001 Round 1: a deliberately small MCP stdio proxy with one long-poll tool.
// The proxy only waits for a letter and returns the envelope. It never reads the
// blackboard and never creates a receipt.

import { promises as fs } from 'node:fs';
import path from 'node:path';
import { McpServer } from '@modelcontextprotocol/server';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';

const runDir = process.env.RELAY_RUN_DIR;
if (!runDir) {
  console.error('RELAY_RUN_DIR is required');
  process.exit(2);
}

const runtimeDir = path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'proxy-events.jsonl');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const inboxPath = path.join(runDir, 'mailbox', 'inbox', 'letter-001.json');
const maxWaitMs = Number(process.env.RELAY_MAX_WAIT_MS ?? 1_200_000);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function appendEvent(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    ...event,
  };
  await fs.appendFile(eventsPath, `${JSON.stringify(record)}\n`, 'utf8');
}

async function writeAtomic(filePath, content) {
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}`;
  const handle = await fs.open(tmp, 'w', 0o600);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}

function readEnvelope(raw) {
  const parsed = JSON.parse(raw);
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('letter is not a JSON object');
  }
  // Only these three envelope fields ever cross the MCP boundary. In
  // particular, no marker field can be forwarded to the waiting session.
  if (
    typeof parsed.taskId !== 'string' ||
    parsed.taskId.length === 0 ||
    !Number.isInteger(parsed.round) ||
    typeof parsed.material !== 'string' ||
    parsed.material.length === 0
  ) {
    throw new Error('letter envelope lacks taskId, round, or material');
  }
  return {
    taskId: parsed.taskId,
    round: parsed.round,
    material: parsed.material,
  };
}

const server = new McpServer({
  name: 'squid-relay-mcp-mvp',
  version: '0.1.0',
});

server.registerTool(
  'receive',
  {
    title: 'Wait for the next relay letter',
    description:
      'Block until the squid-relay messenger places a letter in this trial employee inbox. ' +
      'Returns only the envelope fields taskId, round, and material. Call with an empty object.',
    inputSchema: {},
  },
  async (_args, extra) => {
    const callId = String(extra?.requestId ?? `receive-${Date.now()}`);
    const waitStartEpoch = Date.now();
    const signal = extra?.signal;

    await appendEvent({ event: 'receive_call', callId });
    await appendEvent({ event: 'wait_started', callId, waitStartEpoch });
    await writeAtomic(
      waitingPath,
      `${JSON.stringify(
        {
          state: 'waiting',
          callId,
          pid: process.pid,
          epochMs: waitStartEpoch,
          iso: new Date(waitStartEpoch).toISOString(),
        },
        null,
        2
      )}\n`
    );

    const deadline = waitStartEpoch + maxWaitMs;
    try {
      while (Date.now() < deadline) {
        if (signal?.aborted) {
          await appendEvent({
            event: 'receive_aborted',
            callId,
            elapsedMs: Date.now() - waitStartEpoch,
          });
          await writeAtomic(
            waitingPath,
            `${JSON.stringify(
              {
                state: 'aborted',
                callId,
                epochMs: Date.now(),
                elapsedMs: Date.now() - waitStartEpoch,
              },
              null,
              2
            )}\n`
          );
          throw new Error('receive() was cancelled before a letter arrived');
        }

        let raw = null;
        try {
          raw = await fs.readFile(inboxPath, 'utf8');
        } catch (error) {
          if (error?.code !== 'ENOENT') throw error;
        }

        if (raw !== null) {
          let envelope;
          try {
            envelope = readEnvelope(raw);
          } catch (error) {
            // A non-atomic writer may be observed mid-write. Keep waiting for
            // a complete, valid envelope instead of returning partial data.
            if (error instanceof SyntaxError || /envelope/.test(String(error?.message))) {
              await sleep(50);
              continue;
            }
            throw error;
          }
          const returnedAtEpoch = Date.now();
          await appendEvent({
            event: 'letter_seen',
            callId,
            envelope,
            waitedMs: returnedAtEpoch - waitStartEpoch,
          });
          await appendEvent({
            event: 'tool_return',
            callId,
            returned: envelope,
            returnedAtEpoch,
            waitedMs: returnedAtEpoch - waitStartEpoch,
          });
          await writeAtomic(
            waitingPath,
            `${JSON.stringify(
              {
                state: 'returned',
                callId,
                returnedAtEpoch,
                waitedMs: returnedAtEpoch - waitStartEpoch,
              },
              null,
              2
            )}\n`
          );
          return {
            content: [{ type: 'text', text: JSON.stringify(envelope) }],
          };
        }
        await sleep(100);
      }

      await appendEvent({
        event: 'receive_timeout',
        callId,
        waitedMs: Date.now() - waitStartEpoch,
      });
      await writeAtomic(
        waitingPath,
        `${JSON.stringify(
          {
            state: 'timeout',
            callId,
            epochMs: Date.now(),
            waitedMs: Date.now() - waitStartEpoch,
          },
          null,
          2
        )}\n`
      );
      throw new Error('receive() timed out before a letter arrived');
    } catch (error) {
      await appendEvent({
        event: 'receive_error',
        callId,
        name: error?.name ?? 'Error',
        message: String(error?.message ?? error).slice(0, 300),
        elapsedMs: Date.now() - waitStartEpoch,
      });
      throw error;
    }
  }
);

process.on('SIGTERM', async () => {
  try {
    await appendEvent({ event: 'proxy_signal', signal: 'SIGTERM' });
  } finally {
    process.exit(0);
  }
});

process.on('uncaughtException', async (error) => {
  try {
    await appendEvent({
      event: 'proxy_uncaught',
      message: String(error?.message ?? error).slice(0, 300),
    });
  } finally {
    process.exit(1);
  }
});

await server.connect(new StdioServerTransport());
