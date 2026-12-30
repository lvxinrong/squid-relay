import os from 'node:os';
import path from 'node:path';

export const PLUGIN_VERSION = '0.1.0';
export const PLUGIN_NAME = 'squid-relay-dsh';
export const PROTOCOL_VERSION = 1;
export const DEFAULT_MAX_FRAME_BYTES = 1024 * 1024;
export const DEFAULT_GATEWAY_TIMEOUT_MS = 10_000;
export const DEFAULT_GATEWAY_RETRIES = 2;
export const DEFAULT_RETRY_DELAY_MS = 200;

function readValue(config, key) {
  if (config === null || config === undefined || typeof config !== 'object') return undefined;
  const value = config[key];
  if (value !== null && typeof value === 'object' && typeof value.get === 'function') {
    return value.get();
  }
  return value;
}

function expandHome(value) {
  if (typeof value !== 'string') return value;
  if (value === '~') return os.homedir();
  if (value.startsWith('~/')) return path.join(os.homedir(), value.slice(2));
  return value;
}

function absolutePath(value, label) {
  const expanded = expandHome(value);
  if (typeof expanded !== 'string' || expanded.trim() === '') {
    throw new Error(label + ' must be a non-empty absolute path');
  }
  if (!path.isAbsolute(expanded)) {
    throw new Error(label + ' must be an absolute path');
  }
  return path.normalize(expanded);
}

function positiveInt(value, fallback, label, max = Number.MAX_SAFE_INTEGER) {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value <= 0 || value > max) {
    throw new Error(label + ' must be a positive integer');
  }
  return value;
}

function nonNegativeInt(value, fallback, label) {
  if (value === undefined) return fallback;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(label + ' must be a non-negative integer');
  }
  return value;
}

export function resolveConfig(rawConfig) {
  const home = os.homedir();
  const profileDir = readValue(rawConfig, 'stateDir') === undefined && process.env.DSH_PROFILE_DIR
    ? process.env.DSH_PROFILE_DIR
    : undefined;
  const defaultStateDir = profileDir
    ? path.join(profileDir, 'squid-relay-dsh')
    : path.join(home, '.dsh', 'squid-relay-dsh');
  const pluginSocket = absolutePath(
    readValue(rawConfig, 'pluginSocket') ?? path.join(home, '.squid-relay', 'run', 'dsh.sock'),
    'pluginSocket',
  );
  const hostSocket = absolutePath(
    readValue(rawConfig, 'hostSocket') ?? path.join(home, '.squid-relay', 'run', 'dsh-host.sock'),
    'hostSocket',
  );
  const stateDir = absolutePath(readValue(rawConfig, 'stateDir') ?? defaultStateDir, 'stateDir');
  if (pluginSocket === hostSocket) {
    throw new Error('pluginSocket and hostSocket must be different paths');
  }
  return {
    pluginSocket,
    hostSocket,
    leasePath: hostSocket + '.lease.json',
    stateDir,
    stateFile: path.join(stateDir, 'state.json'),
    maxFrameBytes: positiveInt(readValue(rawConfig, 'maxFrameBytes'), DEFAULT_MAX_FRAME_BYTES, 'maxFrameBytes', 64 * 1024 * 1024),
    gatewayTimeoutMs: positiveInt(readValue(rawConfig, 'gatewayTimeoutMs'), DEFAULT_GATEWAY_TIMEOUT_MS, 'gatewayTimeoutMs', 10 * 60 * 1000),
    gatewayRetries: nonNegativeInt(readValue(rawConfig, 'gatewayRetries'), DEFAULT_GATEWAY_RETRIES, 'gatewayRetries'),
    retryDelayMs: nonNegativeInt(readValue(rawConfig, 'retryDelayMs'), DEFAULT_RETRY_DELAY_MS, 'retryDelayMs'),
    pollIntervalMs: positiveInt(readValue(rawConfig, 'pollIntervalMs'), 5_000, 'pollIntervalMs', 10 * 60 * 1000),
  };
}
