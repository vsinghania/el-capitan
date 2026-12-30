import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { ElCapitanClient, ElCapitanWorker, ExactJson, Sha256Handler } from 'el-capitan-sdk';

const [project, go_binary] = process.argv.slice(2);
const endpoint = 'http://127.0.0.1:' + process.env.WORKFLOW_HTTP_PORT;
const string_schema = { type: 'string' };
const text_schema = objectSchema({ value: string_schema });
const processed_schema = objectSchema({ processed: string_schema });
const result_schema = objectSchema({ processed: string_schema, sha256: string_schema });

function objectSchema(properties) {
  return { type: 'object', properties, required: Object.keys(properties), additionalProperties: false };
}

function compose(args, description) {
  try {
    return execFileSync('docker', ['compose', '-p', project, '--env-file', '.env.demo', ...args], {
      encoding: 'utf8', timeout: 15000, stdio: ['ignore', 'pipe', 'pipe']
    });
  } catch {
    throw new Error(description + ' failed. Inspect the isolated demo service with docker compose logs.');
  }
}

function admin(...args) {
  return compose(['exec', '-T', 'el-capitan', 'el-capitan', ...args], args.slice(0, 2).join(' '));
}

function broker(...args) {
  return compose(['exec', '-T', 'rabbitmq', 'rabbitmqctl', ...args], 'RabbitMQ ' + args[0]);
}

function node(key, definition, input, depends_on = []) {
  return { key, kind: 'task', definition, input, depends_on };
}

function fromNode(node, pointer = '') {
  return { $ref: { source: 'node_output', node, pointer } };
}

const checksum_handler = new Sha256Handler();

async function registerWorkflow(client, signal) {
  const definitions = {};
  for (const [operation, input_schema, output_schema] of [
    ['validate', text_schema, text_schema],
    ['process', text_schema, processed_schema],
    ['aggregate', result_schema, result_schema]
  ]) {
    const name = 'demo.' + operation;
    const { version } = await client.task_definitions.register({
      name, idempotency_key: name + '.v1', input_schema, output_schema
    }, { signal });
    definitions[operation] = { name, version: version.version };
  }

  const { version } = await client.workflow_definitions.register({
    name: 'demo.fan-out', idempotency_key: 'demo.fan-out.v1',
    input_schema: text_schema, output_schema: result_schema,
    nodes: [
      node('validate', definitions.validate, { $ref: { source: 'workflow_input', pointer: '' } }),
      node('process', definitions.process, fromNode('validate'), ['validate']),
      node('checksum', checksum_handler.definition, fromNode('validate'), ['validate']),
      node('aggregate', definitions.aggregate, {
        processed: fromNode('process', '/processed'),
        sha256: fromNode('checksum', '/sha256')
      }, ['process', 'checksum'])
    ],
    output: fromNode('aggregate')
  }, { signal });
  return { name: version.name, version: version.version };
}

function startGoWorker(api_key, broker_url) {
  const child = spawn(go_binary, [], {
    stdio: ['ignore', 'inherit', 'inherit'],
    env: { ...process.env, WORKFLOW_SERVICE_URL: endpoint, WORKFLOW_API_KEY: api_key, BROKER_URL: broker_url }
  });

  const exited = new Promise(resolve => {
    child.once('exit', (code, signal) => resolve(signal ?? code));
    child.once('error', () => resolve('could not start'));
  });
  return { child, exited };
}

async function runWorkflow(client, definition, signal) {
  const value = 'El Capitan';
  const sha256 = createHash('sha256').update(value).digest('hex');
  const { run } = await client.workflow_runs.submit({
    idempotency_key: 'demo-run', definition, input: { value }
  }, { signal });
  console.log('Submitted', run.id);

  for (;;) {
    const current = await client.workflow_runs.get(run.id, { signal });
    if (current.status === 'succeeded') {
      if (current.result?.processed !== value.toUpperCase() || current.result?.sha256 !== sha256) {
        throw new Error('Unexpected fan-in result');
      }
      console.log('Validate input (Go) → Process data (Go) + Generate checksum (TypeScript) → Aggregate (Go)');
      console.log(ExactJson.stringify(current.result));
      return;
    }
    if (current.status === 'failed') throw new Error('Workflow ' + run.id + ' failed');
    await delay(300, undefined, { signal });
  }
}

async function runDemo() {
  const shutdown = new AbortController();
  for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => shutdown.abort());
  const budget = AbortSignal.any([shutdown.signal, AbortSignal.timeout(45000)]);

  const suffix = randomBytes(8).toString('hex');
  const name = 'demo-' + suffix;
  const { tenant, api_key: credential, broker_credentials } = JSON.parse(
    admin('tenant', 'create', '--name', name, '--idempotency-key', name));
  const api_key = credential.key;
  const broker_url = broker_credentials.url;
  let go_worker;
  let node_worker;
  try {
    admin('builtin', 'install');
    const client = ElCapitanClient.create({ endpoint, api_key });
    const definition = await registerWorkflow(client, budget);

    go_worker = startGoWorker(api_key, broker_url);
    const worker = ElCapitanWorker.create({
      endpoint, api_key, broker_url, worker_id: 'demo-typescript',
      handlers: [checksum_handler]
    });
    node_worker = worker.run(shutdown.signal);
    await Promise.race([
      runWorkflow(client, definition, budget),
      go_worker.exited.then(exit => { throw new Error('Go worker exited: ' + exit); }),
      node_worker.then(() => { throw new Error('TypeScript worker stopped'); })
    ]);
  } finally {
    shutdown.abort();
    if (go_worker !== undefined) {
      go_worker.child.kill('SIGTERM');
      const kill = setTimeout(() => go_worker.child.kill('SIGKILL'), 8000);
      await go_worker.exited;
      clearTimeout(kill);
    }
    await node_worker?.catch(() => {});
    try {
      broker('delete_user', tenant.broker.username);
    } finally {
      admin('api-key', 'revoke', '--key-id', credential.id);
    }
  }
}

try {
  await runDemo();
} catch (error) {
  console.error('El Capitan demo failed:', error.message);
  process.exitCode = 1;
}
