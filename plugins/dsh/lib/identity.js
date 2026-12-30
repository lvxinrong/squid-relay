import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { createHash } from 'node:crypto';
import { nonEmptyString } from './framing.js';

export const TERMINAL_TYPE = 'dsh';

export function deriveHostId() {
  const rawProfile = process.env.DSH_PROFILE_DIR;
  const base = typeof rawProfile === 'string' && rawProfile.length > 0 && path.isAbsolute(rawProfile)
    ? rawProfile
    : path.join(os.homedir(), '.dsh');
  let canonical = path.resolve(base);
  try { canonical = fs.realpathSync.native(canonical); } catch { /* install path may not exist yet */ }
  const digest = createHash('sha256')
    .update('squid-relay-dsh-host\u0000')
    .update(canonical)
    .digest('hex')
    .slice(0, 32);
  return 'dsh-' + digest;
}

export function canonicalProject(hostCtx, session) {
  const workingDirectory = hostCtx.get?.('workingDirectory');
  let project;
  if (workingDirectory !== undefined) {
    if (typeof workingDirectory.host === 'function') {
      const remote = workingDirectory.host(session);
      if (remote !== undefined) throw new Error('remote execution host is not supported');
    }
    project = workingDirectory.get(session);
  } else {
    project = session.header?.cwd;
  }
  if (!nonEmptyString(project) || !path.isAbsolute(project)) {
    throw new Error('session project directory is missing or not absolute');
  }
  let resolved = path.resolve(project);
  try {
    resolved = fs.realpathSync.native(resolved);
  } catch {
    // A canonical header path may no longer exist on disk; lexical resolution is the fallback.
  }
  return resolved;
}

export function sessionIdentity(hostCtx, hostId, agentOrSession) {
  const session = agentOrSession.session ?? agentOrSession;
  if (session.header?.origin !== undefined) {
    throw new Error('only ordinary DSH sessions can become Relay workers');
  }
  const sessionId = agentOrSession.id ?? session.id ?? session.header?.id;
  const project = canonicalProject(hostCtx, session);
  const identity = {
    terminal_type: TERMINAL_TYPE,
    host_id: hostId,
    project,
    session_id: sessionId,
  };
  if (!nonEmptyString(identity.host_id) || !nonEmptyString(identity.project)
    || !nonEmptyString(identity.session_id) || !path.isAbsolute(identity.project)) {
    throw new Error('host session identity is incomplete');
  }
  return identity;
}

const SESSION_KEYS = ['terminal_type', 'host_id', 'project', 'session_id'];

export function validSessionIdentity(session) {
  if (session === null || typeof session !== 'object' || Array.isArray(session)) return false;
  const keys = Object.keys(session);
  if (keys.length !== SESSION_KEYS.length) return false;
  return SESSION_KEYS.every(key => Object.prototype.hasOwnProperty.call(session, key) && nonEmptyString(session[key]));
}

export function sameSession(a, b) {
  if (!validSessionIdentity(a) || !validSessionIdentity(b)) return false;
  return SESSION_KEYS.every(key => a[key] === b[key]);
}

export function publicSession(session) {
  return {
    terminal_type: session.terminal_type,
    host_id: session.host_id,
    project: session.project,
    session_id: session.session_id,
  };
}
