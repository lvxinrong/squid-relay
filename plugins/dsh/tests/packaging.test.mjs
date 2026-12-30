import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const packageDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const manifest = JSON.parse(fs.readFileSync(path.join(packageDir, 'package.json'), 'utf8'));

function collectFiles(dir, out = []) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) collectFiles(full, out);
    else out.push(full);
  }
  return out;
}

function listed(relative) {
  if (manifest.files.includes(relative)) return true;
  return manifest.files.some((entry) => {
    if (!entry.includes('*')) return relative === entry || relative.startsWith(entry + '/');
    const pattern = new RegExp('^' + entry.split('*').map(part => part.replace(/[.+?^$(){}|[\]\\]/g, '\\$&')).join('[^/]+') + '$');
    return pattern.test(relative);
  });
}

test('package manifest is a valid DSH Host bundle with clean runtime files', () => {
  assert.equal(manifest.name, 'squid-relay-dsh');
  assert.equal(manifest.version, '0.1.0');
  assert.equal(manifest.private, true);
  assert.equal(manifest.type, 'module');
  assert.equal(manifest.engines.dsh, '^0.4.1-alpha.1');
  assert.equal(manifest.dsh.bundle.patch, './cordis.patch.yml');
  assert.equal(manifest.exports['.'], './index.js');
  assert.equal(manifest.exports['./package.json'], './package.json');
  assert.equal(manifest.dependencies, undefined);
  assert.equal(manifest.devDependencies, undefined);
  assert.equal(manifest.scripts.install, undefined);
  assert.equal(manifest.scripts.postinstall, undefined);
  assert.equal(manifest.scripts.preinstall, undefined);
  assert.ok(fs.existsSync(path.join(packageDir, 'cordis.patch.yml')));
  const patch = fs.readFileSync(path.join(packageDir, 'cordis.patch.yml'), 'utf8');
  assert.match(patch, /id:\s*squid-relay-dsh/);
  assert.match(patch, /name:\s*squid-relay-dsh/);
  assert.equal(fs.existsSync(path.join(packageDir, 'index.js')), true);
  for (const required of ['index.js', 'cordis.patch.yml', 'icon.svg', 'README.md', 'REPORT.md', 'docs/CAPABILITY.md', 'docs/HOST-PROTOCOL.md', 'locale/en.json', 'locale/zh.json']) {
    assert.ok(listed(required), required + ' is not covered by package files');
    assert.ok(fs.existsSync(path.join(packageDir, required)), required + ' missing on disk');
  }
  for (const file of collectFiles(path.join(packageDir, 'lib'))) {
    const rel = path.relative(packageDir, file).split(path.sep).join('/');
    assert.ok(listed(rel), rel + ' not covered by package files');
  }
  assert.equal(listed('tests/unit.test.mjs'), false);
  assert.equal(listed('tests/fake-host.mjs'), false);

  // No runtime state, credentials, logs, or socket files live inside the package source.
  const allFiles = collectFiles(packageDir);
  for (const file of allFiles) {
    assert.equal(/\.(sock|log|tgz)$/.test(file), false, 'forbidden artifact ' + file);
    assert.equal(/(state|lease)\.json$/.test(file), false, 'forbidden state ' + file);
    assert.equal(/id_(rsa|ed25519)|credentials/i.test(file), false, 'forbidden credential file ' + file);
  }
  for (const rel of ['README.md', 'REPORT.md', 'docs/CAPABILITY.md', 'docs/HOST-PROTOCOL.md']) {
    assert.doesNotMatch(fs.readFileSync(path.join(packageDir, rel), 'utf8'), /file:\/\/|\/(?:Users|home)\/[^/]+\//);
  }
  // Runtime JS has no third-party imports, no host package imports, no TCP/HTTP servers.
  for (const rel of ['index.js', ...collectFiles(path.join(packageDir, 'lib')).map(f => path.relative(packageDir, f).split(path.sep).join('/'))]) {
    const source = fs.readFileSync(path.join(packageDir, rel), 'utf8');
    assert.equal(/from ['"]@deepseek-ai\//.test(source), false, rel + ' imports a host package');
    assert.equal(/child_process/.test(source), false, rel + ' spawns a child process');
    assert.equal(/\bhttp\b|\bfetch\(/.test(source), false, rel + ' uses HTTP');
    assert.equal(/\/(?:Users|home)\/[^/]+\//.test(source), false, rel + ' contains a user path');
    assert.equal(/BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY/.test(source), false, rel + ' contains a key');
  }
});

test('locale metadata and icon meet bundle display constraints', () => {
  for (const locale of ['en', 'zh']) {
    const meta = JSON.parse(fs.readFileSync(path.join(packageDir, 'locale', locale + '.json'), 'utf8')).meta;
    assert.equal(typeof meta.title, 'string');
    assert.ok(meta.title.length > 0 && meta.description.length > 20);
    assert.equal(/https?:\/\/|<[^>]+>/.test(meta.title + meta.description), false);
    assert.equal(meta.detail, undefined);
  }
  const iconPath = path.join(packageDir, 'icon.svg');
  const icon = fs.readFileSync(iconPath, 'utf8');
  assert.ok(fs.statSync(iconPath).size <= 256 * 1024);
  assert.match(icon, /width="36" height="36" viewBox="0 0 36 36"/);
  for (const forbidden of ['<script', '<style', '<text', '<image', '<foreignObject', 'onload=', 'javascript:']) {
    assert.equal(icon.includes(forbidden), false, 'icon contains ' + forbidden);
  }
});
