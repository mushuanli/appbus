import assert from 'node:assert/strict';
import {createRequire} from 'node:module';

const require = createRequire(import.meta.url);
const entries = ['../dist/core/index', '../dist/server/index'];

async function verify(core, server) {
  const schema = core.createSchema(value => value);
  const operations = new server.InMemoryOperationStore();
  const router = new server.AppBusServerRouter({
    contract: {protocolVersion: core.APPBUS_PROTOCOL_VERSION, queries: {}, topics: {}, streams: {},
      commands: {submit: {input: schema, output: schema, idempotency: 'L2_RECORD'}}},
    operationStore: operations,
  });
  router.registerCommand('submit', async () => {
    throw new core.BusError({code: 'CONFLICT', message: 'Revision must be refreshed', details: {code: 'STALE_REVISION'}});
  });
  const response = await router.handle({method: 'POST', path: '/api/v1/bus/command/submit',
    headers: {'idempotency-key': 'submit-1'}, body: {}, auth: {userId: 'fixture'}});
  assert.equal(response.status, 409);
  const receipt = await operations.get('fixture', 'submit-1');
  assert.equal(receipt.status, 'failed');
  assert.equal(receipt.error.outcome, 'failed');
  assert.deepEqual(receipt.error.details, {code: 'STALE_REVISION'});
}

await verify(...await Promise.all(entries.map(entry => import(entry + '.js'))));
await verify(...entries.map(entry => require(entry + '.cjs')));
