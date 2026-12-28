// RL-006 trial-supervisor preset rules. These are structural checks for the
// scripted rehearsal, not a substitute for a real superior's quality review.
// The Relay messenger/Proxy never imports or applies these rules.

export const TITLE = 'DSH 值班与断线排查卡';
export const REQUIRED_REFS = Object.freeze([
  'evidence/refs/RL-004-verification-excerpt.json',
  'evidence/refs/RL-005-status-after-a-fault.json',
  'evidence/refs/RL-005-fault-a.json',
  'evidence/refs/RL-005-B2-report.json',
  'evidence/refs/RL-005-B2-receipt.json',
  'evidence/refs/RL-005-status-after-b-new-task.json',
  'evidence/refs/RL-005-recovery-scenarios.md',
]);
export const REQUIRED_LITERALS = Object.freeze([
  'running_waiting',
  'reportsOnDisk',
  '未接单',
  '已交付但断线',
  '需上级判断',
]);
// Broad enough for a Markdown card with file names while still catching a
// runaway multi-page essay. The task itself asks for a much shorter card.
export const ONE_PAGE_MAX_CHARS = 4000;
export const ONE_PAGE_MAX_LINES = 120;
const SECTION_KEYS = ['等信', '未接单', '已交付但断线', '需上级判断'];

function decompose(text) {
  const lines = String(text ?? '').split(/\r?\n/);
  const headings = [];
  for (let index = 0; index < lines.length; index += 1) {
    const match = lines[index].match(/^##\s*(\d+)[.、:：]\s*(.+?)\s*$/);
    if (match) headings.push({ lineIndex: index, number: Number(match[1]), title: match[2] });
  }
  const sections = {};
  for (let index = 0; index < headings.length; index += 1) {
    const heading = headings[index];
    const end = headings[index + 1]?.lineIndex ?? lines.length;
    const body = lines.slice(heading.lineIndex + 1, end).join('\n').trim();
    sections[heading.number] = {
      heading: lines[heading.lineIndex],
      title: heading.title,
      body,
      charCount: Array.from(body).length,
    };
  }
  return { lines, headings, sections };
}

function baseChecks(text) {
  const decomposed = decompose(text);
  const { sections } = decomposed;
  const checks = {
    hasTitle: String(text ?? '').includes(TITLE),
    section1Waiting: /等信/.test(sections[1]?.title ?? ''),
    section2NotAccepted: /未接单/.test(sections[2]?.title ?? ''),
    section3DeliveredDisconnected: /已交付但断线/.test(sections[3]?.title ?? ''),
    section4NeedsSuperior: /需上级判断/.test(sections[4]?.title ?? ''),
    section1HasBody: (sections[1]?.body.length ?? 0) >= 20,
    section2HasBody: (sections[2]?.body.length ?? 0) >= 20,
    section3HasBody: (sections[3]?.body.length ?? 0) >= 20,
    section4HasBody: (sections[4]?.body.length ?? 0) >= 20,
    withinOnePageChars: Array.from(String(text ?? '')).length <= ONE_PAGE_MAX_CHARS,
    withinOnePageLines: decomposed.lines.length <= ONE_PAGE_MAX_LINES,
    noUnfilledTemplateMarkers: !/(<[^>\n]+>|待补|TODO|TBD)/.test(String(text ?? '')),
  };
  return { checks, decomposed };
}

export function checkDraftCard(text) {
  const { checks } = baseChecks(text);
  const required = [
    'hasTitle',
    'section1Waiting',
    'section2NotAccepted',
    'section3DeliveredDisconnected',
    'section4NeedsSuperior',
    'section1HasBody',
    'section2HasBody',
    'section3HasBody',
    'section4HasBody',
    'withinOnePageChars',
    'withinOnePageLines',
    'noUnfilledTemplateMarkers',
  ];
  return {
    valid: required.every((key) => checks[key] === true),
    checks,
    rule: 'RL-006 draft structure: required four sections with content, bounded one-page card',
  };
}

export function checkRevisionCard(text) {
  const base = baseChecks(text);
  const { sections } = base.decomposed;
  const checks = {
    ...base.checks,
    section5Evidence: /证据出处/.test(sections[5]?.title ?? ''),
    section5HasBody: (sections[5]?.body.length ?? 0) >= 80,
    allRequiredRefsPresent: REQUIRED_REFS.every((ref) =>
      String(text ?? '').includes(ref)
    ),
    requiredLiteralsPresent: REQUIRED_LITERALS.every((literal) =>
      String(text ?? '').includes(literal)
    ),
    bStillWorkingRefsPresent:
      String(text ?? '').includes('evidence/refs/RL-005-B2-report.json') &&
      String(text ?? '').includes('evidence/refs/RL-005-B2-receipt.json') &&
      String(text ?? '').includes('evidence/refs/RL-005-status-after-b-new-task.json'),
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
    rule: 'RL-006 revision: base card plus evidence section citing RL-004/RL-005, including B continuing work',
  };
}

export function validateReceipt(receipt, expected) {
  const checks = {
    taskId: receipt?.taskId === expected.taskId,
    round: receipt?.round === expected.round,
    letterId: receipt?.letterId === expected.letterId,
    material: receipt?.material === expected.material,
    reportPath: receipt?.reportPath === expected.reportPath,
    sessionAlias: receipt?.sessionAlias === expected.sessionAlias,
  };
  return { valid: Object.values(checks).every(Boolean), checks };
}

export function validateCloseAck(ack, expected) {
  const checks = {
    taskId: ack?.taskId === expected.taskId,
    round: ack?.round === expected.round,
    letterId: ack?.letterId === expected.letterId,
    material: ack?.material === expected.material,
    decision: ack?.decision === expected.decision,
    sessionAlias: ack?.sessionAlias === expected.sessionAlias,
  };
  return { valid: Object.values(checks).every(Boolean), checks };
}
