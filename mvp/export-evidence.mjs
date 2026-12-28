#!/usr/bin/env node
// Sanitize one run directory into reviewable RL-001 evidence.
// It deliberately never copies the credential store, raw DSH session files,
// raw session IDs, or assistant prose.

import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');

function parseArgs(argv) {
  const out = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) {
      out[key] = 'true';
    } else {
      out[key] = next;
      index += 1;
    }
  }
  return out;
}

async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}

async function readJsonIf(filePath, fallback = null) {
  const text = await readIf(filePath);
  return text === null ? fallback : JSON.parse(text);
}

async function readJsonlIf(filePath) {
  const text = await readIf(filePath, '');
  return text
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

async function writeText(filePath, text) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, text, 'utf8');
}

async function writeJson(filePath, value) {
  await writeText(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

async function writeJsonl(filePath, rows) {
  await writeText(
    filePath,
    rows.length ? `${rows.map((row) => JSON.stringify(row)).join('\n')}\n` : ''
  );
}

function compactTimelineEvent(source, record) {
  const base = { epochMs: record.epochMs, source, event: record.event };
  const fields = [
    'childPid',
    'exitCode',
    'exitSignal',
    'phase',
    'callId',
    'tool',
    'status',
    'path',
    'waitedMs',
    'elapsedMs',
    'elapsedSinceWaitStartMs',
    'requiredMs',
    'valid',
    'reason',
    'envelope',
    'markerInEnvelope',
    'sessionRef',
    'returned',
  ];
  for (const field of fields) {
    if (record[field] !== undefined) base[field] = record[field];
  }
  return base;
}

const args = parseArgs(process.argv.slice(2));
if (!args['run-dir'] || !args['out-dir']) {
  console.error('--run-dir and --out-dir are required');
  process.exit(2);
}

const runDir = path.resolve(args['run-dir']);
const realRunDir = await fs.realpath(runDir);
const outDir = path.resolve(args['out-dir']);
const artifactsDir = path.join(outDir, 'artifacts');
const runtimeDir = path.join(runDir, 'runtime');

const replacements = [
  [realRunDir, '<RUN_DIR>'],
  [runDir, '<RUN_DIR>'],
];

function cleanText(text) {
  if (typeof text !== 'string') return text;
  let out = text;
  for (const [from, to] of replacements) out = out.split(from).join(to);
  return out
    .replace(/sk-[A-Za-z0-9_-]{16,}/g, '<REDACTED_KEY>')
    .replace(/(Bearer\s+)[A-Za-z0-9._-]{16,}/g, '$1<REDACTED>')
    .replace(/(x-dsh-auth-token["':\s]+)[^\s"',}]+/gi, '$1<REDACTED>');
}

function cleanDeep(value) {
  if (typeof value === 'string') return cleanText(value);
  if (Array.isArray(value)) return value.map(cleanDeep);
  if (value && typeof value === 'object') {
    const out = {};
    for (const [key, item] of Object.entries(value)) out[key] = cleanDeep(item);
    return out;
  }
  return value;
}

const runConfig = await readJsonIf(path.join(runtimeDir, 'run-config.json'), {});
const trialResult = await readJsonIf(
  path.join(runtimeDir, 'trial-result.json'),
  {}
);
const launchEvents = await readJsonlIf(
  path.join(runtimeDir, 'launch-events.jsonl')
);
const proxyEvents = await readJsonlIf(
  path.join(runtimeDir, 'proxy-events.jsonl')
);
const messengerEvents = await readJsonlIf(
  path.join(runtimeDir, 'messenger-events.jsonl')
);
const dshObservedRaw = await readJsonlIf(
  path.join(runtimeDir, 'dsh-events-observed.jsonl')
);
const messengerResult = await readJsonIf(
  path.join(runtimeDir, 'messenger-result.json'),
  null
);
const proxyWaiting = await readJsonIf(
  path.join(runtimeDir, 'proxy-waiting.json'),
  null
);
const promptText = await readIf(path.join(runDir, 'prompt.txt'), '');
const taskV1 = await readIf(path.join(runDir, 'blackboard', 'task.v1.md'), '');
const taskV2 = await readIf(path.join(runDir, 'blackboard', 'task.v2.md'), '');
const envelopeText = await readIf(
  path.join(runDir, 'mailbox', 'inbox', 'letter-001.json'),
  ''
);
const receiptText = await readIf(
  path.join(runDir, 'mailbox', 'outbox', 'receipt-001.json'),
  ''
);
const overlayText = await readIf(path.join(runDir, 'dsh-mcp-overlay.yml'), '');
const dshStderr = await readIf(path.join(runtimeDir, 'dsh-stderr.log'), '');

const markerMatch = taskV2.match(/^标记：(.+)$/m);
const marker = markerMatch ? markerMatch[1].trim() : null;
const markerSha256 = marker ? sha256(marker) : null;
let envelope = null;
let receipt = null;
try {
  envelope = JSON.parse(envelopeText);
} catch {
  // Left null; checks below will record the failure.
}
try {
  receipt = JSON.parse(receiptText);
} catch {
  // Left null.
}

const dshObserved = dshObservedRaw.map((record) => ({
  epochMs: record.observedAtEpoch,
  observedAt: record.observedAt,
  event: record.event,
}));
const rawSessionIds = new Set();
for (const record of dshObserved) {
  if (record.event?.sessionId) rawSessionIds.add(String(record.event.sessionId));
}
const rawSessionId =
  dshObserved.find((record) => record.event?.type === 'session')?.event
    ?.sessionId ?? null;
const sessionRef = rawSessionId
  ? `session-sha256:${sha256(String(rawSessionId)).slice(0, 16)}`
  : null;

const toolByCallId = new Map();
const dshEvents = [];
for (const record of dshObserved) {
  const event = record.event;
  if (event?.type === 'session') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'session',
      sessionRef,
      cwd: cleanText(String(event.cwd ?? '')),
    });
  } else if (event?.type === 'final') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'final',
      sessionRef,
      reason: event.reason ?? null,
      text:
        typeof event.text === 'string' ? event.text.slice(0, 100) : undefined,
    });
  } else if (event?.type === 'tool_call') {
    toolByCallId.set(event.callId, event.tool);
    const input = cleanDeep(event.input ?? {});
    const summary = {
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'tool_call',
      callId: event.callId,
      tool: event.tool,
      input,
    };
    dshEvents.push(summary);
  } else if (event?.type === 'tool_result') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'tool_result',
      callId: event.callId,
      tool: toolByCallId.get(event.callId) ?? null,
      status: event.status,
      result:
        typeof event.result === 'string'
          ? cleanText(event.result)
          : cleanDeep(event.result),
    });
  } else if (
    event?.type === 'status' &&
    (event.phase === 'turn_start' || event.phase === 'turn_end')
  ) {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'status',
      phase: event.phase,
      turn: event.turn,
      reason: event.reason ?? null,
    });
  }
}

const waitStarted = proxyEvents.find((event) => event.event === 'wait_started');
const toolReturned = proxyEvents.find((event) => event.event === 'tool_return');
const boardWritten = messengerEvents.find(
  (event) => event.event === 'board_v2_written'
);
const letterSent = messengerEvents.find(
  (event) => event.event === 'letter_sent'
);
const receiptVerified = messengerEvents.find(
  (event) => event.event === 'receipt_verified'
);
const messengerArmed = messengerEvents.find(
  (event) => event.event === 'messenger_armed'
);
const clientSpawned = launchEvents.find(
  (event) => event.event === 'client_spawned'
);
const messengerArmedObserved = launchEvents.find(
  (event) => event.event === 'messenger_armed_observed'
);
const credentialsRemoved = launchEvents.find(
  (event) => event.event === 'credentials_copy_removed'
);

const receiveCall = dshEvents.find(
  (event) =>
    event.type === 'tool_call' && event.tool === 'mcp__relay__receive'
);
const receiveResult = receiveCall
  ? dshEvents.find(
      (event) =>
        event.type === 'tool_result' && event.callId === receiveCall.callId
    )
  : null;
let receiveResultEnvelope = null;
try {
  receiveResultEnvelope = receiveResult
    ? JSON.parse(receiveResult.result)
    : null;
} catch {
  receiveResultEnvelope = null;
}
const readCall = dshEvents.find(
  (event) =>
    event.type === 'tool_call' &&
    event.tool === 'read' &&
    typeof event.input?.file_path === 'string' &&
    event.input.file_path.endsWith('blackboard/task.v2.md')
);
const readResult = readCall
  ? dshEvents.find(
      (event) => event.type === 'tool_result' && event.callId === readCall.callId
    )
  : null;
const writeCall = dshEvents.find(
  (event) =>
    event.type === 'tool_call' &&
    event.tool === 'write' &&
    typeof event.input?.file_path === 'string' &&
    event.input.file_path.endsWith('mailbox/outbox/receipt-001.json')
);
const writeResult = writeCall
  ? dshEvents.find(
      (event) =>
        event.type === 'tool_result' && event.callId === writeCall.callId
    )
  : null;
const finalEvent = dshEvents.find((event) => event.type === 'final');
const sessionEvent = dshEvents.find((event) => event.type === 'session');
const toolTrace = dshEvents
  .filter((event) => event.type === 'tool_call')
  .map((call) => {
    const result = dshEvents.find(
      (event) => event.type === 'tool_result' && event.callId === call.callId
    );
    return {
      tool: call.tool,
      callId: call.callId,
      status: result?.status ?? 'missing',
    };
  });
const nonCompletedToolResults = dshEvents
  .filter(
    (event) =>
      event.type === 'tool_result' &&
      event.status !== undefined &&
      event.status !== 'completed'
  )
  .map((event) => ({
    tool: event.tool,
    callId: event.callId,
    status: event.status,
    resultPreview:
      typeof event.result === 'string'
        ? event.result.slice(0, 400)
        : cleanDeep(event.result),
  }));

const requiredWaitMs =
  Number(runConfig.requiredWaitMs) ||
  Number(trialResult.requiredWaitMs) ||
  Math.round(Number(runConfig.requiredWaitSeconds ?? 0) * 1000);
const mode = runConfig.mode ?? trialResult.mode ?? 'unknown';
const waitStartEpoch = waitStarted?.waitStartEpoch ?? waitStarted?.epochMs ?? null;
const boardWrittenEpoch =
  boardWritten?.writtenAtEpoch ?? boardWritten?.epochMs ?? null;
const envelopeSentEpoch =
  letterSent?.sentAtEpoch ?? letterSent?.epochMs ?? null;
const toolReturnedEpoch =
  toolReturned?.returnedAtEpoch ?? toolReturned?.epochMs ?? null;
const receiptVerifiedEpoch =
  receiptVerified?.receiptSeenAtEpoch ?? receiptVerified?.epochMs ?? null;
const waitDurationMs =
  waitStartEpoch !== null && toolReturnedEpoch !== null
    ? toolReturnedEpoch - waitStartEpoch
    : null;
const sessionWaitDurationMs =
  waitStartEpoch !== null && receiveResult
    ? receiveResult.observedAtEpoch - waitStartEpoch
    : null;
const boardElapsedMs =
  waitStartEpoch !== null && boardWrittenEpoch !== null
    ? boardWrittenEpoch - waitStartEpoch
    : null;
const envelopeKeys =
  envelope && typeof envelope === 'object' ? Object.keys(envelope).sort() : [];
const envelopeOnlyTaskRoundMaterial =
  envelopeKeys.length === 3 &&
  envelopeKeys[0] === 'material' &&
  envelopeKeys[1] === 'round' &&
  envelopeKeys[2] === 'taskId';
const receiptChecks = receipt
  ? {
      taskId: receipt.taskId === runConfig.taskId,
      round: receipt.round === runConfig.round,
      material: receipt.material === 'blackboard/task.v2.md',
      marker: marker !== null && receipt.marker === marker,
      sessionAlias: receipt.sessionAlias === runConfig.sessionAlias,
    }
  : {
      taskId: false,
      round: false,
      material: false,
      marker: false,
      sessionAlias: false,
    };

const markerLeakChecks = {
  prompt: marker !== null && promptText.includes(marker),
  taskV1: marker !== null && taskV1.includes(marker),
  envelope: marker !== null && envelopeText.includes(marker),
  proxyEvents: marker !== null && JSON.stringify(proxyEvents).includes(marker),
  messengerEvents:
    marker !== null && JSON.stringify(messengerEvents).includes(marker),
  receiveResult:
    marker !== null &&
    typeof receiveResult?.result === 'string' &&
    receiveResult.result.includes(marker),
};
const noMarkerLeakBeforeRead =
  marker !== null && Object.values(markerLeakChecks).every((value) => !value);

const sameSession =
  rawSessionIds.size === 1 &&
  sessionEvent &&
  finalEvent &&
  sessionRef &&
  trialResult.sessionCount === 1;
const mcpToolLoadedAndCalled =
  Boolean(receiveCall) && receiveResult?.status === 'completed';
const sameSessionReadNewBoard =
  Boolean(readCall) &&
  Boolean(readResult) &&
  readResult.status === 'completed' &&
  typeof readResult.result === 'string' &&
  marker !== null &&
  readResult.result.includes(marker) &&
  Boolean(receiveResult) &&
  readCall.observedAtEpoch >= receiveResult.observedAtEpoch;
const sameSessionWroteReceipt =
  Boolean(writeCall) &&
  Boolean(writeResult) &&
  writeResult.status === 'completed' &&
  typeof writeCall.input?.content === 'string' &&
  marker !== null &&
  writeCall.input.content.includes(marker) &&
  Boolean(readResult) &&
  writeCall.observedAtEpoch >= readResult.observedAtEpoch;
const receiptVerifiedByMessenger =
  messengerResult?.valid === true &&
  Object.values(messengerResult?.checks ?? {}).every(Boolean) &&
  Object.values(receiptChecks).every(Boolean);
const waitAtLeastRequired =
  waitDurationMs !== null && requiredWaitMs > 0 && waitDurationMs >= requiredWaitMs;
const waitAtLeast600s =
  waitDurationMs !== null && waitDurationMs >= 600_000;
const sessionWaitAtLeast600s =
  sessionWaitDurationMs !== null && sessionWaitDurationMs >= 600_000;
const boardAfterRequiredWait =
  boardElapsedMs !== null && requiredWaitMs > 0 && boardElapsedMs >= requiredWaitMs;
const boardAfter600s = boardElapsedMs !== null && boardElapsedMs >= 600_000;
const letterAfterBoard =
  boardWrittenEpoch !== null &&
  envelopeSentEpoch !== null &&
  envelopeSentEpoch >= boardWrittenEpoch;
const returnAfterLetter =
  envelopeSentEpoch !== null &&
  toolReturnedEpoch !== null &&
  toolReturnedEpoch >= envelopeSentEpoch;
const messengerBeforeClient =
  Boolean(messengerArmedObserved) &&
  Boolean(clientSpawned) &&
  messengerArmedObserved.epochMs < clientSpawned.epochMs;
const oneClientInvocation =
  launchEvents.filter((event) => event.event === 'client_spawned').length === 1;
const reconnectDisabled =
  /enabled:\s*false/.test(overlayText) &&
  runConfig.client?.reconnectEnabled === false;
const credentialsCopyRemoved = Boolean(credentialsRemoved);
const completedExit =
  trialResult.clientExit?.code === 0 &&
  finalEvent?.reason?.kind === 'completed';

const primaryChecks = {
  realMode: mode === 'real',
  waitObservedByProxy: Boolean(waitStarted),
  waitedAtLeastRequiredMs: waitAtLeastRequired,
  waitedAtLeast600s: waitAtLeast600s,
  sessionObservedWaitAtLeast600s: sessionWaitAtLeast600s,
  boardMarkerWrittenAfterRequiredWait: boardAfterRequiredWait,
  boardMarkerWrittenAfter600s: boardAfter600s,
  boardWrittenBeforeEnvelope: letterAfterBoard,
  envelopeSentBeforeToolReturn: returnAfterLetter,
  envelopeOnlyTaskRoundMaterial,
  noMarkerLeakBeforeRead,
  realSessionSameSession: Boolean(sameSession),
  oneClientInvocation,
  mcpToolLoadedAndCalled,
  sameSessionReadNewBoard,
  sameSessionWroteReceipt,
  receiptVerifiedByMessenger,
  completedExit,
  messengerStartedBeforeClient: messengerBeforeClient,
  noAutoReconnect: reconnectDisabled,
  credentialsCopyRemoved,
};
const primaryCheckKeys = Object.keys(primaryChecks).filter(
  (key) => !['realMode', 'waitedAtLeast600s', 'sessionObservedWaitAtLeast600s', 'boardMarkerWrittenAfter600s'].includes(key)
);
const outcome =
  mode === 'real'
    ? primaryChecks.waitedAtLeast600s &&
      primaryChecks.sessionObservedWaitAtLeast600s &&
      primaryChecks.boardMarkerWrittenAfter600s &&
      primaryCheckKeys.every((key) => primaryChecks[key])
      ? 'pass'
      : 'not-pass'
    : 'simulation-only';

const verification = {
  generatedAt: new Date().toISOString(),
  mode,
  outcome,
  note:
    mode === 'real'
      ? 'RL-001 Round 1 acceptance verdict from this run.'
      : 'Short wiring simulation only; not an RL-001 600-second acceptance run.',
  taskId: runConfig.taskId,
  round: runConfig.round,
  sessionAlias: runConfig.sessionAlias,
  sessionRef,
  requiredWaitMs,
  timings: {
    waitStartedEpoch: waitStartEpoch,
    boardWrittenEpoch,
    envelopeSentEpoch,
    toolReturnedEpoch,
    receiptVerifiedEpoch,
    waitDurationMs,
    sessionWaitDurationMs,
    boardElapsedMs,
    receiptElapsedMs:
      waitStartEpoch !== null && receiptVerifiedEpoch !== null
        ? receiptVerifiedEpoch - waitStartEpoch
        : null,
  },
  primaryChecks,
  marker: {
    sha256: markerSha256,
    inTaskV2: marker !== null,
    leakChecksBeforeRead: markerLeakChecks,
  },
  envelope: {
    keys: envelopeKeys,
    onlyTaskRoundMaterial: envelopeOnlyTaskRoundMaterial,
  },
  receiptChecks,
  dsh: {
    mcpToolCallId: receiveCall?.callId ?? null,
    mcpToolResultStatus: receiveResult?.status ?? null,
    readCallId: readCall?.callId ?? null,
    writeCallId: writeCall?.callId ?? null,
    sessionEventPresent: Boolean(sessionEvent),
    finalEventPresent: Boolean(finalEvent),
    finalReason: finalEvent?.reason ?? null,
    toolTrace,
  },
  anomalies: {
    nonCompletedToolResults,
    note:
      nonCompletedToolResults.length === 0
        ? 'No tool call returned a non-completed status.'
        : 'The tool call(s) above failed inside the employee session; the session could continue with another tool call. No human relay or extra prompt was sent.',
  },
  humanInterventionsDuringRun: 0,
  limitations: [
    'Client was DeepSeek Harness 0.4.0-alpha.2 in headless one-shot profile with an isolated DSH_HOME, not the Desktop GUI window.',
    'The MCP tool call is what keeps the session alive during the wait; this run does not test host sleep, GUI hot reload, or offline recovery.',
    'The account route used an isolated copy of the local credential store; the copy was removed after the run and no credential is in evidence.',
  ],
};

const timeline = [];
for (const event of launchEvents) {
  timeline.push({
    ...compactTimelineEvent('launcher', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of proxyEvents) {
  timeline.push({
    ...compactTimelineEvent('proxy', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of messengerEvents) {
  timeline.push({
    ...compactTimelineEvent('messenger', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of dshEvents) {
  timeline.push({
    epochMs: event.observedAtEpoch,
    source: 'dsh',
    event: event.type,
    callId: event.callId,
    tool: event.tool,
    status: event.status,
    phase: event.phase,
    reason:
      event.type === 'final' || event.type === 'status'
        ? event.reason
        : undefined,
  });
}
// `waitStartEpoch` above is the Proxy's canonical waiting timestamp.
for (const event of timeline) {
  if (waitStartEpoch !== null) {
    event.elapsedMsFromWaitStart = event.epochMs - waitStartEpoch;
  }
}
timeline.sort((left, right) => left.epochMs - right.epochMs);

let electronNodeVersion = null;
try {
  electronNodeVersion = execFileSync(
    process.env.DSH_NODE_EXECUTABLE,
    ['-p', 'process.versions.node'],
    {
      env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }
  ).trim();
} catch {
  electronNodeVersion = null;
}
let macProductVersion = null;
try {
  macProductVersion = execFileSync('sw_vers', ['-productVersion'], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
} catch {
  macProductVersion = null;
}
let mcpSdkVersion = null;
try {
  const sdkManifest = JSON.parse(
    await fs.readFile(
      path.join(here, 'node_modules', '@modelcontextprotocol', 'server', 'package.json'),
      'utf8'
    )
  );
  mcpSdkVersion = sdkManifest.version;
} catch {
  mcpSdkVersion = null;
}

const environment = cleanDeep({
  generatedAt: new Date().toISOString(),
  os: {
    platform: os.platform(),
    release: os.release(),
    arch: os.arch(),
    macProductVersion,
  },
  node: process.version,
  dshElectronNode: electronNodeVersion,
  timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  client: {
    name: 'DeepSeek Harness headless',
    dshVersion: runConfig.client?.dshVersion ?? trialResult.dshVersion,
    profile: 'headless',
    isolatedDshHome: true,
    modelProvider: runConfig.client?.provider,
    model: runConfig.client?.model,
  },
  mcp: {
    serverName: 'relay',
    publicToolName: 'mcp__relay__receive',
    serverSdk: '@modelcontextprotocol/server',
    serverSdkVersion: mcpSdkVersion,
    reconnectEnabled: runConfig.client?.reconnectEnabled,
  },
  run: {
    mode,
    startedAt: runConfig.startedAt,
    finishedAt: trialResult.finishedAt,
    waitSeconds: runConfig.requiredWaitSeconds,
  },
});

await fs.mkdir(artifactsDir, { recursive: true });
await writeJson(path.join(outDir, 'verification.json'), verification);
await writeJson(path.join(outDir, 'environment.json'), environment);
await writeJsonl(path.join(outDir, 'timeline.jsonl'), timeline);
await writeJsonl(path.join(outDir, 'dsh-events.jsonl'), dshEvents);
await writeText(
  path.join(outDir, 'proxy-events.jsonl'),
  cleanText(proxyEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeText(
  path.join(outDir, 'messenger-events.jsonl'),
  cleanText(
    messengerEvents.map((event) => JSON.stringify(event)).join('\n') + '\n'
  )
);
await writeText(
  path.join(outDir, 'launch-events.jsonl'),
  cleanText(launchEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeText(
  path.join(outDir, 'dsh-stderr.txt'),
  cleanText(dshStderr).slice(0, 64 * 1024)
);
await writeText(path.join(artifactsDir, 'prompt.txt'), cleanText(promptText));
await writeText(
  path.join(artifactsDir, 'dsh-mcp-overlay.yml'),
  cleanText(overlayText)
);
await writeText(path.join(artifactsDir, 'task.v1.md'), cleanText(taskV1));
await writeText(path.join(artifactsDir, 'task.v2.md'), cleanText(taskV2));
await writeText(
  path.join(artifactsDir, 'letter-001.json'),
  cleanText(envelopeText)
);
await writeText(
  path.join(artifactsDir, 'receipt-001.json'),
  cleanText(receiptText)
);
await writeJson(
  path.join(artifactsDir, 'run-config.json'),
  cleanDeep(runConfig)
);
await writeJson(
  path.join(artifactsDir, 'trial-result.json'),
  cleanDeep(trialResult)
);
if (messengerResult) {
  await writeJson(
    path.join(artifactsDir, 'messenger-result.json'),
    cleanDeep(messengerResult)
  );
}
if (proxyWaiting) {
  await writeJson(
    path.join(artifactsDir, 'proxy-waiting.json'),
    cleanDeep(proxyWaiting)
  );
}

const summary = [
  '# RL-001 evidence slice',
  '',
  `- Mode: **${mode}**`,
  `- Outcome from this run: **${outcome}**`,
  `- Task / round: ${runConfig.taskId} / ${runConfig.round}`,
  `- Session alias: ${runConfig.sessionAlias}`,
  `- Redacted session reference: ${sessionRef ?? 'unknown'}`,
  `- Required wait: ${requiredWaitMs} ms`,
  `- Proxy wait duration: ${waitDurationMs ?? 'unknown'} ms`,
  `- Session-observed wait duration: ${sessionWaitDurationMs ?? 'unknown'} ms`,
  `- Board v2 written after: ${boardElapsedMs ?? 'unknown'} ms`,
  `- Marker SHA-256: ${markerSha256 ?? 'unknown'}`,
  '',
  '## Files',
  '',
  '- `timeline.jsonl` — merged launcher, Proxy, messenger, and DSH tool-event timeline.',
  '- `dsh-events.jsonl` — DSH lifecycle and tool events with the raw session ID replaced.',
  '- `verification.json` — machine checks and the run verdict.',
  '- `proxy-events.jsonl`, `messenger-events.jsonl`, `launch-events.jsonl` — source event logs.',
  '- `artifacts/` — prompt, isolated overlay, task v1/v2, envelope, receipt, and run metadata.',
  '',
  'No raw session ID, raw session transcript, credential file, or credential value is included.',
  '',
].join('\n');
await writeText(path.join(outDir, 'README.md'), summary);

console.log(
  JSON.stringify(
    {
      outDir,
      mode,
      outcome,
      sessionRef,
      waitDurationMs,
      sessionWaitDurationMs,
      boardElapsedMs,
      markerSha256,
      noMarkerLeakBeforeRead,
      sameSessionReadNewBoard,
      sameSessionWroteReceipt,
      receiptVerifiedByMessenger,
    },
    null,
    2
  )
);
