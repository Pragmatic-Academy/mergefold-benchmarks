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
//
// With SHAPE=parallel it writes workflow/parallel-state.json: a Webhook
// trigger, then a -> [b, c] -> join -> d. `a`'s output goes to both b and c;
// a Merge node (mode append, 2 inputs) waits for both and hands d both
// branches' items, so d runs once per run. Each Code node writes to the state
// as above (a a map, b a list, c a new map, d a new list). n8n has no state
// shared between branches: each branch carries its own copy in its item, so d
// merges the two copies, key by key, taking each key from the branch that
// wrote it last, and throws unless b's list and c's map both arrived.
//   SHAPE=parallel node scripts/make-workflow.js
//
// With STATE=true LLMSTUB=true it writes workflow/chain4-state-llmstub.json:
// chain4-state.json with no waits. step1, step2 and step3 each make one
// request to llmstub's Claude endpoint (http://llmstub:8080/v1/messages,
// ../llmstub) instead of awaiting the timer, through n8n's own HTTP helper,
// and pass its reply on (`replies`, as a, b and c); t0 and t1 then time the
// request. step4 awaits nothing and requests nothing: it checks step2's and
// step3's replies arrived and saves them to the state, under `replies` ({b, c}).
//   STATE=true LLMSTUB=true node scripts/make-workflow.js
//
// With SHAPE=parallel LLMSTUB=true it writes workflow/parallel-state-llmstub.json:
// a, b and c each make that request instead of awaiting the timer and pass
// its reply on (`replies`); d awaits nothing and requests nothing: it checks
// both b's and c's replies arrived and saves them to the state, under
// `replies` ({b, c}).
//   SHAPE=parallel LLMSTUB=true node scripts/make-workflow.js
const fs = require('fs');
const path = require('path');

const steps = ['step1', 'step2', 'step3', 'step4'];
const parallel = process.env.SHAPE === 'parallel';
const state = parallel || process.env.STATE === 'true';
const llmstub = process.env.LLMSTUB === 'true';
if (llmstub && !state) throw new Error('LLMSTUB=true needs STATE=true');
const writes = {
  step1: { map: { a: 1, b: 2, c: 3 } },
  step2: { list: [1, 2, 3] },
  step3: { map: { a: 10, b: 20, c: 30 } },
  step4: { list: [10, 20, 30] },
};
// What a step waits on: a 10 ms timer, or with LLMSTUB=true one request to
// llmstub, failing the step unless the reply has a text block.
const wait = (name) => llmstub ? `const reply = await this.helpers.httpRequest({
  method: 'POST',
  url: 'http://llmstub:8080/v1/messages',
  body: { model: 'llmstub', max_tokens: 256, messages: [{ role: 'user', content: 'Classify the ticket of step ${name}' }] },
  json: true,
});
if (reply?.content?.[0]?.type !== 'text') throw new Error('llmstub: no text block: ' + JSON.stringify(reply));` : `await new Promise((resolve) => setTimeout(resolve, 10));`;
// With LLMSTUB=true, the key each of step1..step3 passes its reply on under.
const replyKey = { step1: 'a', step2: 'b', step3: 'c' };
const code = (name) => llmstub && name === 'step4' ? lastStep(name) : `const t0 = Date.now();
${wait(name)}
const t1 = Date.now();
const prev = $input.first().json;
return [{ json: {
  run: prev.run ?? prev.body.run,
  trail: [...(prev.trail ?? []), '${name}'],
  t: { ...(prev.t ?? {}), ${name}: [t0, t1] },${state ? `
  state: { ...(prev.state ?? {}), ...${JSON.stringify(writes[name])} },` : ''}${llmstub ? `
  replies: { ...(prev.replies ?? {}), ${replyKey[name]}: reply.content[0].text },` : ''}
} }];`;
// step4 with LLMSTUB=true: no wait and no request; saves step2's and step3's
// replies (b and c) to the state, failing unless both arrived.
const lastStep = (name) => `const t0 = Date.now();
const prev = $input.first().json;
const replies = prev.replies ?? {};
if (typeof replies.b !== 'string' || !replies.b || typeof replies.c !== 'string' || !replies.c)
  throw new Error('${name}: missing the replies of step2 and step3: ' + JSON.stringify(replies));
const t1 = Date.now();
return [{ json: {
  run: prev.run ?? prev.body.run,
  trail: [...(prev.trail ?? []), '${name}'],
  t: { ...(prev.t ?? {}), ${name}: [t0, t1] },
  state: { ...(prev.state ?? {}), ...${JSON.stringify(writes[name])}, replies: { b: replies.b, c: replies.c } },
} }];`;

if (parallel) {
  writeParallel();
  return;
}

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

const file = llmstub ? 'chain4-state-llmstub.json' : state ? 'chain4-state.json' : 'chain4.json';
fs.writeFileSync(path.join(__dirname, '..', 'workflow', file), JSON.stringify(workflow, null, 2) + '\n');

// a -> [b, c] -> join -> d, written to workflow/parallel-state.json.
function writeParallel() {
  const pwrites = {
    a: { map: { a: 1, b: 2, c: 3 } },
    b: { list: [1, 2, 3] },
    c: { map: { a: 10, b: 20, c: 30 } },
    d: { list: [10, 20, 30] },
  };
  // a, b and c: one item in, one out. Each records which state keys it wrote
  // and when (`wrote`), so the join can tell each branch's own writes from
  // the copy of a's state it carries.
  const branch = (name) => `const t0 = Date.now();
${wait(name)}
const t1 = Date.now();
const prev = $input.first().json;
const writes = ${JSON.stringify(pwrites[name])};
return [{ json: {
  run: prev.run ?? prev.body.run,
  trail: [...(prev.trail ?? []), '${name}'],
  t: { ...(prev.t ?? {}), ${name}: [t0, t1] },
  state: { ...(prev.state ?? {}), ...writes },
  wrote: { ...(prev.wrote ?? {}), ...Object.fromEntries(Object.keys(writes).map((k) => [k, t1])) },${llmstub ? `
  replies: { ...(prev.replies ?? {}), ${name}: reply.content[0].text },` : ''}
} }];`;
  // d: the join's two items, b's and c's. Merges their states key by key,
  // the latest write winning, checks both branches' writes are there, then
  // writes its own.
  const join = `const t0 = Date.now();
const items = $input.all().map((i) => i.json);
if (items.length !== 2) throw new Error('d: expected 2 items from the join, got ' + items.length);
const run = items[0].run;
if (items.some((i) => i.run !== run)) throw new Error('d: items from different runs');
const state = {}, wrote = {};
for (const i of items)
  for (const [k, v] of Object.entries(i.state ?? {}))
    if (!(k in wrote) || (i.wrote?.[k] ?? 0) > wrote[k]) { state[k] = v; wrote[k] = i.wrote?.[k] ?? 0; }
if (JSON.stringify(state.list) !== '[1,2,3]' || JSON.stringify(state.map) !== '{"a":10,"b":20,"c":30}')
  throw new Error('d: branches not merged: ' + JSON.stringify(state));
${llmstub ? `const replies = Object.assign({}, ...items.map((i) => i.replies ?? {}));
if (typeof replies.b !== 'string' || !replies.b || typeof replies.c !== 'string' || !replies.c)
  throw new Error('d: missing b\\'s or c\\'s reply: ' + JSON.stringify(replies));` : `await new Promise((resolve) => setTimeout(resolve, 10));`}
const t1 = Date.now();
const trail = [];
for (const i of items) for (const s of i.trail ?? []) if (!trail.includes(s)) trail.push(s);
const t = Object.assign({}, ...items.map((i) => i.t ?? {}), { d: [t0, t1] });
return [{ json: {
  run,
  trail: [...trail, 'd'],
  t,
  state: { ...state, ...${JSON.stringify(pwrites.d)}${llmstub ? ', replies: { b: replies.b, c: replies.c }' : ''} },
} }];`;
  const code = (id, name, position, jsCode) => ({
    id, name, type: 'n8n-nodes-base.code', typeVersion: 2, position,
    parameters: { mode: 'runOnceForAllItems', language: 'javaScript', jsCode },
  });
  const nodes = [
    {
      id: '00000000-0000-4000-8000-000000000100',
      name: 'Webhook',
      type: 'n8n-nodes-base.webhook',
      typeVersion: 2,
      position: [0, 0],
      webhookId: '7a4c2d3b-5e6f-4a71-9b8c-0d1e2f3a4b5c',
      parameters: { httpMethod: 'POST', path: 'parallel', responseMode: 'onReceived', options: {} },
    },
    code('00000000-0000-4000-8000-000000000101', 'a', [220, 0], branch('a')),
    code('00000000-0000-4000-8000-000000000102', 'b', [440, -120], branch('b')),
    code('00000000-0000-4000-8000-000000000103', 'c', [440, 120], branch('c')),
    {
      id: '00000000-0000-4000-8000-000000000104',
      name: 'join',
      type: 'n8n-nodes-base.merge',
      typeVersion: 3.2,
      position: [660, 0],
      parameters: { mode: 'append', numberInputs: 2 },
    },
    code('00000000-0000-4000-8000-000000000105', 'd', [880, 0], join),
  ];
  const to = (node, index = 0) => ({ node, type: 'main', index });
  const connections = {
    Webhook: { main: [[to('a')]] },
    a: { main: [[to('b'), to('c')]] },
    b: { main: [[to('join', 0)]] },
    c: { main: [[to('join', 1)]] },
    join: { main: [[to('d')]] },
  };
  const workflow = {
    id: 'parallelbench001',
    name: 'parallel',
    active: false,
    nodes,
    connections,
    settings: { executionOrder: 'v1' },
    pinData: {},
  };
  fs.writeFileSync(path.join(__dirname, '..', 'workflow', llmstub ? 'parallel-state-llmstub.json' : 'parallel-state.json'), JSON.stringify(workflow, null, 2) + '\n');
}
