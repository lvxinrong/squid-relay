// Only the DSH runtime and model are synthetic. Use the plugin's default sockets.
import assert from 'node:assert/strict';
import readline from 'node:readline';
import { FakeHost, deferred } from '../../../../plugins/dsh/tests/fake-host.mjs';
import * as plugin from '../../../../plugins/dsh/index.js';
import { RESUME_CONTINUATION_TEXT } from '../../../../plugins/dsh/lib/signal.js';

const [project, target, neighbor, mode] = process.argv.slice(2);
const gate = deferred();
const host = new FakeHost({dir: process.env.HOME + '/dsh-fixture'});
const service = await host.loadPlugin(plugin, {});
const {agent} = host.createSession({id: target, cwd: project});
host.createSession({id: neighbor, cwd: project});
host.focusedSessionId = neighbor;
host.model = async ({agent: actual, messages}) => {
  assert.equal(actual.id, target);
  const first = host.metrics.modelStarts === 1;
  assert.equal(messages[0].content[0].text, first ? 'DSH-material' : RESUME_CONTINUATION_TEXT);
  if (!first) assert.ok(!JSON.stringify(messages).includes('DSH-material'));
  console.log('started');
  await gate.promise;
  if (mode === 'resume' && first) return {interrupted: true};
  return {answer: '  DSH-answer\n'};
};
const input = readline.createInterface({input:process.stdin});
try {
  for await (const line of input) {
    if (line === 'release') gate.resolve();
    else if (line === 'stop') break;
    else {
      const reply = await host.executeCommand('/relay bind ' + line, agent);
      assert.equal(reply.result.kind,'success');
      assert.equal(host.metrics.modelStarts,0);
      console.log('bound');
    }
  }
  gate.resolve();
  await host.waitIdle();
  assert.equal(host.metrics.modelStarts, mode === 'resume' ? 2 : 1);
} finally {
  input.close();
  await service.dispose();
  await host.close();
}
