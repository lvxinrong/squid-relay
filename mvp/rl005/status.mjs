#!/usr/bin/env node
// RL-005 read-only status reader. Reopens persisted records, separates WORK
// state (deliveries, acceptance, pending letters) from CONNECTION state
// (process observations and recorded Proxy fault). It never writes, and it does
// not infer that a DSH session ended because its Proxy exited.

import { promises as fs } from 'node:fs';
import path from 'node:path';
import { inspectPersistence } from './recovery.mjs';

function parseArgs(argv) {
  const out = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) out[key] = 'true';
    else {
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
  const raw = await readIf(filePath);
  return raw === null ? fallback : JSON.parse(raw);
}
async function readJsonlIf(filePath) {
  const raw = await readIf(filePath);
  if (raw === null) return [];
  return raw
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line));
}
function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (error?.code === 'ESRCH') return false;
    if (error?.code === 'EPERM') return true;
    throw error;
  }
}
const basename = (value) =>
  typeof value === 'string' ? value.split('/').pop() : null;

const args = parseArgs(process.argv.slice(2));
if (!args.root) {
  console.error('--root is required');
  process.exit(2);
}
const root = path.resolve(args.root);
const selected = args.employee
  ? [args.employee]
  : args.employees
    ? String(args.employees).split(',').filter(Boolean)
    : ['a', 'b'];
const now = Date.now();
const ledger =
  (await readJsonIf(path.join(root, 'runtime', 'review-ledger.json'), null)) ??
  { entries: [] };
const ownership =
  (await readJsonIf(path.join(root, 'runtime', 'dsh-ownership.json'), null)) ??
  { employees: [] };
const launchEvents = await readJsonlIf(
  path.join(root, 'runtime', 'launch-events.jsonl')
);
const cleanupStarted = launchEvents.find(
  (event) => event.event === 'cleanup_started'
);
const allClientsClosed = launchEvents.find(
  (event) => event.event === 'all_clients_closed'
);

const employees = {};
for (const key of selected) {
  const dir = path.join(root, 'employees', key);
  const bindings = await readJsonIf(
    path.join(dir, 'runtime', 'task-bindings.json'),
    null
  );
  const recipient = bindings?.recipient ?? null;
  if (!recipient) {
    employees[key] = {
      employeeKey: key,
      employee: null,
      error: 'task-bindings.json/recipient not found',
    };
    continue;
  }
  const snapshot = await inspectPersistence(dir, recipient);
  const fault = await readJsonIf(
    path.join(root, 'runtime', 'faults', `${key}.json`),
    null
  );
  const owner = ownership.employees?.find((item) => item.employeeKey === key);
  const entries = (ledger.entries ?? []).filter(
    (entry) => entry.employeeKey === key
  );
  const reportByFile = new Map(
    snapshot.reports.map((record) => [record.fileName, record])
  );
  const receiptByFile = new Map(
    snapshot.workReceipts.map((record) => [record.fileName, record])
  );
  const ledgerLetterIds = new Set(entries.map((entry) => entry.letterId));
  const deliveries = entries.map((entry) => {
    const reportFile = basename(entry.reportPath);
    const receiptFile = basename(entry.receiptPath);
    const report = reportByFile.get(reportFile) ?? null;
    const receipt = receiptByFile.get(receiptFile) ?? null;
    const reportMatchesLedger =
      Boolean(report) && report.sha256 === entry.reportSha256;
    const receiptMatchesLedger =
      Boolean(receipt) && receipt.sha256 === entry.receiptSha256;
    let state;
    if (entry.acceptance === 'accepted') {
      state = reportMatchesLedger && receiptMatchesLedger
        ? 'delivered_accepted'
        : 'accepted_but_files_changed_or_missing';
    } else {
      state =
        reportMatchesLedger && receiptMatchesLedger
          ? 'delivered_pending_acceptance'
          : 'delivery_file_missing_or_changed';
    }
    return {
      taskId: entry.taskId,
      round: entry.round,
      letterId: entry.letterId,
      material: entry.material,
      reportPath: entry.reportPath,
      receiptPath: entry.receiptPath,
      reportPresent: Boolean(report),
      receiptPresent: Boolean(receipt),
      reportMatchesLedger,
      receiptMatchesLedger,
      deliveryVerified: entry.deliveryVerified === true,
      acceptance: entry.acceptance ?? 'pending',
      acceptedAtEpoch: entry.acceptedAtEpoch ?? null,
      state,
    };
  });
  const unledgeredReports = snapshot.reports.filter(
    (record) => !ledgerLetterIds.has(record.data?.letterId)
  );
  const unledgeredReceipts = snapshot.workReceipts.filter(
    (record) => !ledgerLetterIds.has(record.data?.letterId)
  );
  const pendingLetters = snapshot.pendingLetters.map((letter) => ({
    letterId: letter.letterId,
    taskId: letter.taskId,
    round: letter.round,
    kind: letter.kind,
    material: letter.material,
    consumed: false,
  }));
  const tasks = {};
  for (const entry of entries) {
    tasks[entry.taskId] ??= { taskId: entry.taskId, deliveries: [], pendingLetters: [] };
    tasks[entry.taskId].deliveries.push(
      deliveries.find(
        (item) =>
          item.taskId === entry.taskId &&
          item.letterId === entry.letterId
      )
    );
  }
  for (const letter of pendingLetters) {
    tasks[letter.taskId] ??= {
      taskId: letter.taskId,
      deliveries: [],
      pendingLetters: [],
    };
    tasks[letter.taskId].pendingLetters.push(letter);
  }
  for (const task of Object.values(tasks)) {
    const states = task.deliveries.map((item) => item.state);
    task.pendingCount = task.pendingLetters.length;
    task.accepted = states.some((state) => state === 'delivered_accepted');
    if (states.some((state) => state.includes('changed') || state.includes('missing'))) {
      task.state = 'delivery_file_problem';
    } else if (task.deliveries.length > 0 && task.pendingCount > 0) {
      task.state = 'some_deliveries_pending_acceptance_and_pending_letters';
    } else if (task.deliveries.length > 0) {
      task.state = task.accepted
        ? 'delivered_accepted'
        : 'delivered_pending_acceptance';
    } else {
      task.state = 'pending_not_accepted';
    }
  }
  const work = {
    tasks: Object.values(tasks),
    counts: {
      reportsOnDisk: snapshot.reports.length,
      workReceiptsOnDisk: snapshot.workReceipts.length,
      closeAckPresent: Boolean(snapshot.closeAck),
      ledgerDeliveries: entries.length,
      pendingLetters: pendingLetters.length,
    },
    pendingLetters,
    consistency: {
      unledgeredReportFiles: unledgeredReports.map((item) => item.fileName),
      unledgeredReceiptFiles: unledgeredReceipts.map((item) => item.fileName),
      allLedgerReportsMatchPersistedFile: deliveries.every(
        (item) => item.reportMatchesLedger
      ),
      allLedgerReceiptsMatchPersistedFile: deliveries.every(
        (item) => item.receiptMatchesLedger
      ),
      pendingAcceptanceCount: deliveries.filter(
        (item) => item.acceptance !== 'accepted'
      ).length,
      acceptedCount: deliveries.filter(
        (item) => item.acceptance === 'accepted'
      ).length,
      automaticAcceptance: false,
    },
    state: deliveries.some((item) => item.state.includes('changed'))
      ? 'delivery_file_problem'
      : pendingLetters.length > 0
        ? 'pending_letters_present'
        : deliveries.every((item) => item.acceptance === 'accepted')
          ? 'delivered_accepted'
          : 'delivered_pending_acceptance',
    automaticActions: [],
  };

  const proxyPid =
    fault?.proxy?.pid ??
    owner?.proxyPid ??
    snapshot.proxyWaiting?.pid ??
    null;
  const dshPid = fault?.dshAtObservation?.pid ?? owner?.dshPid ?? null;
  const proxyAliveNow = pidAlive(proxyPid);
  const dshAliveNow = pidAlive(dshPid);
  let connection;
  if (fault) {
    connection = {
      recordedFault: {
        fault: fault.fault,
        proxyPid: fault.proxy?.pid ?? null,
        killSignal: fault.kill?.signal ?? null,
        killRequestedAtEpoch: fault.kill?.requestedAtEpoch ?? null,
        exitObservedAtEpoch: fault.kill?.exitObservedAtEpoch ?? null,
        exitObserved: fault.kill?.exitObserved === true,
        lastConfirmedAction: fault.lastConfirmedAction ?? null,
        ownershipChecks: fault.ownershipChecks ?? null,
        dshAtObservation: fault.dshAtObservation ?? null,
        sessionRecovery: 'unknown',
        sessionExitInferredFromProxyExit: false,
        noAutomaticProxyRestartObserved:
          fault.noAutomaticProxyRestartObserved ?? null,
        automaticActions: fault.automaticActions ?? [],
      },
      proxy: {
        status: fault.kill?.exitObserved === true ? 'exit_observed' : 'unknown',
        pid: proxyPid,
        aliveNow: proxyAliveNow,
      },
      dsh: {
        processPid: dshPid,
        aliveAtFaultObservation:
          fault.dshAtObservation?.alive ??
          fault.dshAtObservation?.running ??
          null,
        aliveNow: dshAliveNow,
        sessionRecovery: 'unknown',
        sessionHealthProven: false,
        note:
          'Proxy exit evidence does not prove the DSH session ended; current liveness is only a process-existence observation',
      },
    };
  } else {
    const persisted = snapshot.proxyWaiting;
    connection = {
      proxy: {
        status: !persisted
          ? 'no_wait_record_observed'
          : proxyAliveNow === true
            ? persisted.state === 'waiting'
              ? 'running_waiting'
              : `running_${persisted.state ?? 'unknown'}`
            : 'not_running_at_observation',
        pid: proxyPid,
        aliveNow: proxyAliveNow,
        lastPersistedWaiting: persisted ?? null,
        note:
          'If the process is not alive now, the exit reason must be read from launch/fault events; it is not inferred here',
      },
      dsh: {
        processPid: dshPid,
        aliveNow: dshAliveNow,
        sessionRecovery: 'unknown',
        sessionHealthProven: false,
        note: 'Process existence is not a claim that the DSH session is healthy or recoverable',
      },
    };
  }
  connection.checkedAtEpoch = now;
  connection.observationMethod =
    'process.kill(pid, 0) for current existence; recorded fault from external supervisor';
  connection.trialLifecycle = {
    cleanupStartedAtEpoch: cleanupStarted?.epochMs ?? null,
    allClientsClosedAtEpoch: allClientsClosed?.epochMs ?? null,
    note:
      'Current non-liveness after cleanup does not change the historical observations above',
  };
  connection.workConnectionSeparated = true;
  connection.automaticActions = [];

  employees[key] = {
    employeeKey: key,
    employee: recipient,
    workspace: `employees/${key}`,
    work,
    connection,
    letterRecordClassification: snapshot.letters.map((letter) => {
      const reportFiles = snapshot.reports
        .filter((record) => record.data?.letterId === letter.letterId)
        .map((record) => record.fileName);
      return {
        letterId: letter.letterId,
        taskId: letter.taskId,
        round: letter.round,
        consumed: (snapshot.proxyState.consumedLetterIds ?? []).includes(
          letter.letterId
        ),
        pending: snapshot.pendingLetterIds.includes(letter.letterId),
        reportFiles,
      };
    }),
  };
}

process.stdout.write(
  `${JSON.stringify(
    {
      generatedAt: new Date(now).toISOString(),
      generatedAtEpoch: now,
      mode: 'rl005-read-only-status',
      reader: {
        pid: process.pid,
        node: process.version,
        writesPerformed: false,
        sessionRecovery: 'unknown',
        note:
          'This reader only reopens persisted files and observes process existence; it does not send letters, create receipts, restart Proxies or wake anyone',
      },
      workConnectionSeparated: true,
      employees,
    },
    null,
    2
  )}\n`
);
