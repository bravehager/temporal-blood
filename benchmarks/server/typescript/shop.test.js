// What a test in TypeScript looks like (docs/TEST_SERVER.md).
//
// usage: TEST_SERVER=/path/to/temporal-blood-server node --test shop.test.js
const assert = require('node:assert');
const { test, before, after } = require('node:test');
const { Client } = require('@temporalio/client');
const { TestWorkflowEnvironment } = require('@temporalio/testing');
const { Worker, bundleWorkflowCode, Runtime, DefaultLogger, makeTelemetryFilterString } = require('@temporalio/worker');

Runtime.install({ logger: new DefaultLogger('ERROR'), telemetryOptions: { logging: { filter: makeTelemetryFilterString({ core: 'ERROR' }), forward: {} } } });
const executable = { type: 'existing-path', path: process.env.TEST_SERVER };
const options = { taskQueue: 'shop', workflowExecutionTimeout: '1 day' };
let env, workflowBundle;

before(async () => {
  env = await TestWorkflowEnvironment.createLocal({ server: { executable, extraArgs: ['--time-skipping'] } });
  workflowBundle = await bundleWorkflowCode({ workflowsPath: require.resolve('./workflows'), logger: new DefaultLogger('ERROR') });
});
after(() => env.teardown());

function shop() {
  const charges = [];
  return {
    charges,
    charge: async (order) => { if (!charges.includes(order)) charges.push(order); },
    chargeWithoutKey: async (order) => { charges.push(order); },
    ship: async () => {},
  };
}

// A namespace has a clock and faults of its own. Each of `faults` is a run, one after
// another with the same worker. `run` gets a client, and what was charged.
async function inNamespace(namespace, faults, run) {
  const service = env.connection.workflowService;
  await service.registerNamespace({ namespace, workflowExecutionRetentionPeriod: { seconds: 86400 } });
  const { charges, ...activities } = shop();
  const worker = await Worker.create({ connection: env.nativeConnection, namespace, taskQueue: 'shop', workflowBundle, activities });
  const client = new Client({ connection: env.connection, namespace });
  await worker.runUntil(async () => {
    for (const each of faults) {
      charges.length = 0;
      await service.updateNamespace({ namespace, updateInfo: { data: { faults: each } } });
      try {
        await run(client, charges);
      } catch (e) {
        const { namespaceInfo } = await service.describeNamespace({ namespace });
        throw new Error(`${e.message}\n${namespaceInfo.data.story}`);
      }
    }
  });
}

const seeds = (n, faults) => Array.from({ length: n }, (_, seed) => `seed=${seed} ${faults}`);

const chargedOnce = (workflow) => async (client, charges) => {
  const begun = Date.now();
  const handle = await client.workflow.start(workflow, { ...options, workflowId: 'order-1', args: ['order-1'] });
  assert.equal(await handle.result(), 'shipped');
  const { startTime, closeTime } = await handle.describe();
  assert(closeTime - startTime >= 3_600_000 && Date.now() - begun < 10_000);
  assert.deepEqual(charges, ['order-1']);
};

test('an order waits its hour in no time', () => inNamespace('calm', [''], chargedOnce('right')));

test('an order is charged once, whatever fails', () => inNamespace('right', seeds(200, 'workers_fail=often'), chargedOnce('right')));

test('a charge without a key is found, and the story says how', () =>
  assert.rejects(inNamespace('twice', seeds(200, 'workers_fail=often'), chargedOnce('chargesTwice')), (e) => {
    console.log(e.message);
    return /its worker died before it said so/.test(e.message);
  }));

test("it stands in for Temporal's test server", async () => {
  const env = await TestWorkflowEnvironment.createTimeSkipping({ server: { executable } });
  const { charges, ...activities } = shop();
  const worker = await Worker.create({ connection: env.nativeConnection, taskQueue: 'shop', workflowBundle, activities });
  const begun = await env.currentTimeMs();
  await worker.runUntil(chargedOnce('right')(env.client, charges));
  await env.sleep('1 day');
  assert((await env.currentTimeMs()) - begun > 25 * 3_600_000);
  await env.teardown();
});
