// Writes workflow/chain4.json: a Webhook trigger, then step1 -> step2 ->
// step3 -> step4, each a Code node that awaits a 10 ms timer and passes the
// run's id on, appending its name and its own start and end times, so the
// analysis can check each run's steps ran once, in order, and split each
// step's time into the sleep and the engine's share.
//   node scripts/make-workflow.js
//
// With STATE=true it writes workflow/chain4-state.json instead, whose steps
// also keep a state, as the other engines' state-writes runs do: step1 writes
// a map and step2 a list, which step3 and step4 overwrite, each replacing the
// key's whole value, as in the other engines.
const fs = require('fs');
const path = require('path');

const steps = ['step1', 'step2', 'step3', 'step4'];
const state = process.env.STATE === 'true';
const writes = {
  step1: { map: { a: 1, b: 2, c: 3 } },
  step2: { list: [1, 2, 3] },
  step3: { map: { a: 10, b: 20, c: 30 } },
  step4: { list: [10, 20, 30] },
};
const code = (name) => `const t0 = Date.now();
await new Promise((resolve) => setTimeout(resolve, 10));
const t1 = Date.now();
const prev = $input.first().json;
return [{ json: {
  run: prev.run ?? prev.body.run,
  trail: [...(prev.trail ?? []), '${name}'],
  t: { ...(prev.t ?? {}), ${name}: [t0, t1] },${state ? `
  state: { ...(prev.state ?? {}), ...${JSON.stringify(writes[name])} },` : ''}
} }];`;

const nodes = [
  {
    id: '00000000-0000-4000-8000-000000000000',
    name: 'Webhook',
    type: 'n8n-nodes-base.webhook',
    typeVersion: 2,
    position: [0, 0],
    webhookId: '6f3b1c2a-4d5e-4f60-8a7b-9c0d1e2f3a4b',
    parameters: { httpMethod: 'POST', path: 'chain4', responseMode: 'onReceived', options: {} },
  },
  ...steps.map((name, i) => ({
    id: `00000000-0000-4000-8000-00000000000${i + 1}`,
    name,
    type: 'n8n-nodes-base.code',
    typeVersion: 2,
    position: [220 * (i + 1), 0],
    parameters: { mode: 'runOnceForAllItems', language: 'javaScript', jsCode: code(name) },
  })),
];

const order = ['Webhook', ...steps];
const connections = {};
for (let i = 0; i < order.length - 1; i++) {
  connections[order[i]] = { main: [[{ node: order[i + 1], type: 'main', index: 0 }]] };
}

const workflow = {
  id: 'chain4bench00001',
  name: 'chain4',
  active: false,
  nodes,
  connections,
  settings: { executionOrder: 'v1' },
  pinData: {},
};

fs.writeFileSync(path.join(__dirname, '..', 'workflow', state ? 'chain4-state.json' : 'chain4.json'), JSON.stringify(workflow, null, 2) + '\n');
