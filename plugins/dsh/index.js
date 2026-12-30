/** Host half of the Squid Relay Worker bundle for DSH. */
import { RelayService } from './lib/service.js';

export const name = 'squid-relay-dsh';
export const inject = ['agents', 'sessions', 'commands'];

export async function apply(ctx, config = {}) {
  const service = new RelayService(ctx, config);
  await service.start();
  ctx.effect(() => () => service.stop(), 'squid-relay-dsh.lifecycle');
}
