// Runs the engine and the example application on the local Workers runtime and checks a few
// graphs from start to end. Build both Workers first:
//
//   (cd crates/stepwell-cloudflare && worker-build --release)
//   (cd examples/books-worker && worker-build --release)
//   node scripts/cloudflare.mjs [--tasks 2000]
//
// WRANGLER is the command that starts wrangler, by default `npx wrangler@4`.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { cpSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { parseArgs } from 'node:util';

const { values: options } = parseArgs({ options: { tasks: { type: 'string', default: '0' }, batch: { type: 'string', default: '1' } } });
const root = path.resolve(import.meta.dirname, '..');
const directory = mkdtempSync(path.join(tmpdir(), 'stepwell-'));
const [command, ...prefix] = (process.env.WRANGLER ?? 'npx wrangler@4').split(' ');
const environment = { ...process.env, CI: '1', WRANGLER_SEND_METRICS: 'false', WRANGLER_HIDE_BANNER: 'true' };

const tokens = {};
const entries = ['client', 'executor', 'admin'].map((scope) => {
  tokens[scope] = `swt_${randomBytes(32).toString('base64url')}`;
  const sha256 = createHash('sha256').update(tokens[scope]).digest('hex');
  return { name: `app-${scope}`, namespace: 'app', scope, sha256 };
});
const newSinkKey = () => `whsec_${randomBytes(32).toString('base64')}`;
const eventsKey = newSinkKey();
const secrets = {
  engine: {
    STEPWELL_TOKENS: JSON.stringify(entries),
    STEPWELL_KEYS: JSON.stringify({ current: 1, keys: { 1: randomBytes(32).toString('base64') } }),
    SINK_BOOKS_KEY: eventsKey,
    SINK_FORGED_KEY: newSinkKey(),
  },
  app: {
    STEPWELL_CLIENT_TOKEN: tokens.client,
    STEPWELL_EXECUTOR_TOKEN: tokens.executor,
    STEPWELL_EVENTS_KEY: eventsKey,
  },
};

/** Copies a Worker with its configuration, but uses the finished build and new secrets. */
function prepare(name, source) {
  const target = path.join(directory, name);
  mkdirSync(target);
  cpSync(path.join(root, source, 'build'), path.join(target, 'build'), { recursive: true });
  const text = readFileSync(path.join(root, source, 'wrangler.jsonc'), 'utf8');
  writeFileSync(path.join(target, 'wrangler.jsonc'), text.replace(/^ *"build": .*\n/m, '').replace('"max_batch_size": 1,', `"max_batch_size": ${options.batch},`));
  const lines = Object.entries(secrets[name]).map(([key, value]) => `${key}='${value}'\n`);
  writeFileSync(path.join(target, '.dev.vars'), lines.join(''));
  return path.join(target, 'wrangler.jsonc');
}

const configs = [
  prepare('engine', 'crates/stepwell-cloudflare'),
  prepare('app', 'examples/books-worker'),
];
// The same destination with a key that the application does not have.
const sink = /"books": (\{ "service": "SINK_BOOKS".*?"secret_name": )"SINK_BOOKS_KEY" \}/;
const complete = readFileSync(configs[0], 'utf8');
assert.match(complete, sink);
writeFileSync(configs[0], complete.replace(sink, '$&, "forged": $1"SINK_FORGED_KEY" }'));
// The engine and the application need each other, so the first deployment of the engine has no
// sinks.
const withoutSinks = path.join(directory, 'engine/first.jsonc');
const lines = readFileSync(configs[0], 'utf8').split('\n');
writeFileSync(withoutSinks, lines.filter((line) => !line.includes('SINK')).join('\n'));
const state = path.join(directory, 'state');
const migrations = path.join(root, 'examples/books-worker/migrations');
cpSync(migrations, path.join(directory, 'app/migrations'), { recursive: true });
execFileSync(
  command,
  [...prefix, 'd1', 'migrations', 'apply', 'books', '--local', '--persist-to', state, '-c', configs[1]],
  { cwd: directory, env: environment, stdio: ['ignore', 'ignore', 'inherit'] },
);

const port = await new Promise((resolve) => {
  const server = createServer().listen(0, '127.0.0.1', () => {
    const { port } = server.address();
    server.close(() => resolve(port));
  });
});
let log = '';
let wrangler;
function start(engine) {
  wrangler = spawn(
    command,
    [...prefix, 'dev', '-c', engine, '-c', configs[1], '--port', String(port), '--persist-to', state, '--test-scheduled', '--show-interactive-dev-session=false'],
    { cwd: directory, env: environment, stdio: ['ignore', 'pipe', 'pipe'], detached: true },
  );
  wrangler.stdout.on('data', (data) => (log += data));
  wrangler.stderr.on('data', (data) => (log += data));
}
async function stop() {
  if (wrangler.exitCode !== null) return;
  const stopped = new Promise((resolve) => wrangler.once('exit', resolve));
  process.kill(-wrangler.pid, 'SIGTERM');
  await Promise.race([stopped, sleep(10_000)]);
  await sleep(1000);
}

const base = `http://127.0.0.1:${port}`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function call(scope, method, url, body) {
  const response = await fetch(base + url, {
    method,
    headers: { authorization: `Bearer ${tokens[scope]}`, 'content-type': 'application/json' },
    body: body && JSON.stringify(body),
  });
  const text = await response.text();
  return { status: response.status, body: text && JSON.parse(text) };
}

async function until(what, seconds, check) {
  const end = Date.now() + seconds * 1000;
  for (;;) {
    const result = await check().catch(() => undefined);
    if (result) return result;
    if (Date.now() > end) throw new Error(`waited too long: ${what}`);
    await sleep(100);
  }
}

/** Queries the traces of the local runtime. Returns nothing if this version has none. */
async function query(sql) {
  const url = `${base}/cdn-cgi/local/explorer/api/local/observability/query`;
  const headers = { 'content-type': 'application/json' };
  const response = await fetch(url, { method: 'POST', headers, body: JSON.stringify({ sql }) });
  return response.ok ? (await response.json()).result.rows : undefined;
}

/** How many requests to an address each invocation of a Worker has sent, the highest first. */
async function calls(service, address) {
  const counts = await query(`SELECT count(*) FROM spans WHERE service = '${service}' AND name = 'fetch'
    AND json(attributes) LIKE '%${address}%' GROUP BY trace_id, parent_id ORDER BY 1 DESC`);
  if (!counts) console.log('this version of wrangler does not tell how many requests a Worker has sent');
  return counts?.map(([count]) => count);
}

const page = (number, failures = 0) => ({
  key: `page-${number}`,
  kind: 'render',
  pool: 'render',
  class: 5,
  after: [],
  payload: { number, failures },
});
const book = (pages, failures) => ({
  owner: 'user-42',
  sink: 'books',
  tasks: [
    ...Array.from({ length: pages }, (_, index) => page(index + 1, index ? 0 : failures)),
    {
      key: 'book',
      kind: 'bind',
      pool: 'cpu',
      class: 2,
      after: Array.from({ length: pages }, (_, index) => ({ key: `page-${index + 1}`, on: 'succeeded' })),
      payload: null,
    },
  ],
});
const settled = (id, revision, seconds) =>
  until(`${id} settles`, seconds, async () => {
    const { body } = await call('client', 'GET', `/v1/graphs/${id}`);
    const isDone = body.state === 'settled' && body.revision === revision;
    return isDone && body.events.acked_seq === body.events.last_seq && body;
  });

const running = () =>
  until('the engine starts', 60, async () => (await call('admin', 'GET', '/v1/info')).status === 200);

try {
  // The first deployment of the engine accepts everything except graphs with a sink.
  start(withoutSinks);
  await running();
  const none = { owner: 'user-42', tasks: [] };
  assert.equal((await call('client', 'PUT', '/v1/graphs/first', { ...none, sink: 'books' })).body.error.code, 'unknown_sink');
  assert.equal((await call('client', 'PUT', '/v1/graphs/first', none)).status, 201);
  assert.equal((await call('client', 'DELETE', '/v1/graphs/first')).status, 202);
  await stop();
  start(configs[0]);
  await running();
  assert.equal((await call('client', 'GET', '/v1/info')).body.host, 'cloudflare');

  // Requests are checked.
  assert.equal((await fetch(`${base}/v1/info`)).status, 401);
  assert.equal((await fetch(`${base}/internal/sweep`, { method: 'POST' })).status, 401);
  assert.equal((await call('client', 'PUT', '/v1/graphs/a', book(1, 0))).body.error.code, 'unknown_pool');
  const settings = { route: 'missing', capacity: 4, max_attempt_ms: 60_000 };
  assert.equal((await call('admin', 'PUT', '/v1/pools/render', settings)).body.error.code, 'unknown_route');

  for (const [pool, capacity] of [['render', 8], ['cpu', 1]]) {
    const answer = await call('admin', 'PUT', `/v1/pools/${pool}`, { ...settings, route: 'workers', capacity });
    assert.equal(answer.status, 200, JSON.stringify(answer.body));
  }
  assert.deepEqual((await call('admin', 'GET', '/v1/pools')).body.pools, ['cpu', 'render']);

  // A body can come without its length, but not without a limit.
  const stream = async (graph, parts) => {
    const headers = { authorization: `Bearer ${tokens.client}`, 'content-type': 'application/json' };
    const body = ReadableStream.from(parts.map((part) => Buffer.from(part)));
    return (await fetch(`${base}/v1/graphs/${graph}`, { method: 'PUT', headers, body, duplex: 'half' })).status;
  };
  const text = JSON.stringify(book(1, 0));
  assert.equal(await stream('in-parts', [text.slice(0, 20), text.slice(20)]), 201);
  assert.equal(await stream('too-large', Array(9).fill(' '.repeat(1 << 20))), 413);

  // A graph runs to its end, including a retry, and the application receives its events.
  const submission = book(5, 1);
  const submitted = await call('client', 'PUT', '/v1/graphs/book-1', submission);
  assert.equal(submitted.status, 201, JSON.stringify(submitted.body));
  assert.equal((await call('client', 'PUT', '/v1/graphs/book-1', submission)).body.replayed, true);
  const first = await settled('book-1', 1, 40);
  assert.equal(first.tasks.succeeded, 6);
  const { body: result } = await call('client', 'GET', '/v1/graphs/book-1/tasks/book');
  assert.equal(result.result.length, 5);
  const { body: retried } = await call('client', 'GET', '/v1/graphs/book-1/tasks/page-1');
  assert.equal(retried.attempts, 2);

  // An amendment runs only what has changed.
  const amendment = { base_revision: 1, put: [{ ...page(2), payload: { number: 20, failures: 0 } }], remove: [], rerun: [] };
  assert.equal((await call('client', 'PATCH', '/v1/graphs/book-1', amendment)).status, 200);
  await settled('book-1', 2, 60);
  const { body: list } = await call('client', 'GET', '/v1/graphs/book-1/tasks');
  const generations = Object.fromEntries(list.tasks.map((task) => [task.key, task.generation]));
  assert.deepEqual(generations, { 'page-1': 1, 'page-2': 2, 'page-3': 1, 'page-4': 1, 'page-5': 1, book: 2 });

  // The sweep runs without an error, and graphs can be listed and deleted.
  assert.equal((await fetch(`${base}/__scheduled?cron=*+*+*+*+*`)).status, 200);
  const graphs = (await call('admin', 'GET', '/v1/graphs')).body.graphs;
  assert.deepEqual(graphs.map((entry) => entry.graph), ['book-1']);
  assert.equal((await call('client', 'DELETE', '/v1/graphs/book-1')).status, 202);
  assert.equal((await call('client', 'GET', '/v1/graphs/book-1')).status, 404);
  await until('the catalog forgets the graph', 20, async () => {
    return (await call('admin', 'GET', '/v1/graphs')).body.graphs.length === 0;
  });

  // The application refuses events with a wrong signature.
  const forged = { owner: 'user-42', sink: 'forged', tasks: [{ ...page(1), payload: 'not a page' }] };
  assert.equal((await call('client', 'PUT', '/v1/graphs/forged', forged)).status, 201);
  await until('the application refuses the events', 40, async () => log.includes('were not accepted by forged'));
  const refused = await until('the forged graph settles', 40, async () => {
    const { body } = await call('client', 'GET', '/v1/graphs/forged');
    return body.state === 'settled' && body;
  });
  assert.equal(refused.events.acked_seq, 0);
  assert.equal((await call('client', 'DELETE', '/v1/graphs/forged')).status, 202);

  // Every outcome was stored once.
  const folder = path.join(state, 'v3/d1/miniflare-D1DatabaseObject');
  const file = readdirSync(folder).find((name) => name.endsWith('.sqlite') && name !== 'metadata.sqlite');
  const rows = new DatabaseSync(path.join(folder, file)).prepare('SELECT task, generation FROM outcome').all();
  assert.equal(rows.length, 8);

  // A long backlog of events takes more pushes than one request may make. The rest follows in an
  // alarm and not only when the engine repeats an unanswered push after one minute.
  const skipped = 2_700;
  const broken = { ...page(0), payload: 'not a page' };
  const rest = Array.from({ length: skipped }, (_, index) => ({ ...page(index + 1), after: [{ key: 'page-0', on: 'succeeded' }] }));
  const backlog = { owner: 'user-42', sink: 'books', tasks: [broken, ...rest] };
  assert.equal((await call('client', 'PUT', '/v1/graphs/backlog', backlog)).status, 201);
  await until('the task fails', 40, async () => {
    return (await call('client', 'GET', '/v1/graphs/backlog')).body.state === 'settled';
  });
  const { tasks: counts } = await settled('backlog', 1, 40);
  assert.deepEqual([counts.failed, counts.skipped], [1, skipped]);
  const pushes = await calls('stepwell', 'https://sink/');
  assert(!pushes || (pushes.length > 1 && pushes[0] <= 25), `pushes of each request: ${pushes}`);
  console.log('the engine and the application work together');

  const tasks = Number(options.tasks);
  if (tasks > 0) {
    const names = { ...settings, route: 'workers', capacity: 100 };
    await call('admin', 'PUT', '/v1/pools/render', names);
    const graph = { owner: 'user-42', tasks: Array.from({ length: tasks }, (_, index) => page(index + 1)) };
    let started = Date.now();
    assert.equal((await call('client', 'PUT', '/v1/graphs/many', graph)).status, 201);
    console.log(`submit ${tasks} tasks: ${((Date.now() - started) / 1000).toFixed(2)} s`);
    started = Date.now();
    await until('all tasks are finished', 300, async () => {
      return (await call('client', 'GET', '/v1/graphs/many')).body.state === 'settled';
    });
    console.log(`run them: ${Math.round((tasks * 1000) / (Date.now() - started))} tasks/s`);
    // A batch shares the calls of its invocation.
    const requests = await calls('books', 'https://stepwell/');
    assert(!requests || requests[0] <= 28, `requests of each batch: ${requests}`);
    console.log(`requests of a batch: ${requests?.[0]}`);
  }
} catch (error) {
  // Reads of the state repeat many times and say nothing.
  console.error(log.split('\n').filter((line) => !/GET .* 200 OK/.test(line)).join('\n').slice(-6000));
  const { body } = await call('client', 'GET', '/v1/graphs/book-1/tasks').catch(() => ({}));
  console.error(JSON.stringify(body, null, 1)?.slice(0, 3000));
  throw error;
} finally {
  await stop();
  rmSync(directory, { recursive: true, force: true });
}
