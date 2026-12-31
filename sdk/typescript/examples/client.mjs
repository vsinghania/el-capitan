import { setTimeout } from 'node:timers/promises';
import { APIError, ElCapitanClient, ExactJson, LosslessNumber, TransportError } from 'el-capitan-sdk';

class ClientExample {
  constructor(client, operation_id) {
    this.client = client;
    this.operation_id = operation_id;
    this.options = { signal: AbortSignal.timeout(30_000) };
  }

  static create() {
    const client = ElCapitanClient.create({
      endpoint: process.env.WORKFLOW_SERVICE_URL ?? 'http://127.0.0.1:8080',
      api_key: process.env.WORKFLOW_API_KEY,
      retry: { max_retries: 2, initial_backoff_ms: 200, max_backoff_ms: 2000 },
      operation_timeout_ms: 15_000
    });
    const operation_id = process.env.WORKFLOW_EXAMPLE_ID;
    if (!operation_id) throw new Error('Set WORKFLOW_EXAMPLE_ID to a stable name for this example run');
    return new ClientExample(client, operation_id);
  }

  async registerSumContracts() {
    const output_schema = { type: 'object', required: ['sum'], properties: { sum: { type: 'integer' } } };
    for (const [version, field] of [[1n, 'numbers'], [2n, 'values']]) {
      const { version: registered } = await this.client.task_definitions.register({
        idempotency_key: 'sum-contract-' + version,
        name: 'demo.sum',
        input_schema: {
          type: 'object', required: [field], properties: {
            [field]: { type: 'array', items: { type: 'integer' }, maxItems: 1000 }
          }
        },
        output_schema
      }, this.options);
      if (registered.version !== version) throw new Error('Use a fresh demo.sum name or the documented registration keys');
      console.log(ExactJson.stringify(registered));
    }
  }

  async runSumOperations() {
    const definition = { name: 'demo.sum', version: 1n };
    const input = { numbers: [LosslessNumber.create('9007199254740993'), 2] };
    const { task } = await this.client.tasks.submit({
      idempotency_key: this.operation_id + ':task', definition, input
    }, this.options);
    const task_result = await this.waitForTerminal(() => this.client.tasks.get(task.id, this.options));
    const attempts = await this.client.tasks.listAttempts(task.id, {}, this.options);
    console.log(ExactJson.stringify({ task: task_result, attempts }));

    const spec = {
      nodes: [{ key: 'sum', kind: 'task', definition, input: { $ref: { source: 'workflow_input', pointer: '' } } }],
      output: { $ref: { source: 'node_output', node: 'sum', pointer: '' } }
    };
    const { version } = await this.client.workflow_definitions.register({
      idempotency_key: this.operation_id + ':definition', name: 'demo.sum-workflow', display_name: 'Sum workflow', ...spec
    }, this.options);
    const registered = await this.client.workflow_runs.submit({
      idempotency_key: this.operation_id + ':registered', definition: { name: version.name, version: version.version }, input
    }, this.options);
    const anonymous = await this.client.workflow_runs.submit({
      idempotency_key: this.operation_id + ':anonymous', inline_definition: spec, input
    }, this.options);
    for (const { run } of [registered, anonymous]) {
      const result = await this.waitForTerminal(() => this.client.workflow_runs.get(run.id, this.options));
      console.log(ExactJson.stringify({ run: result }));
    }
  }

  async resumeTask(task_id, suspension_id, input) {
    if (input !== 'true' && input !== 'false') throw new Error('Supply true or false as the resume input');
    const history = await this.client.suspensions.list(task_id, {}, this.options);
    const waiting = await this.client.suspensions.get(task_id, suspension_id, this.options);
    console.log(ExactJson.stringify({ history, waiting }));
    const transition = await this.client.suspensions.resume(task_id, suspension_id, {
      idempotency_key: this.operation_id + ':resume', input: input === 'true'
    }, this.options);
    console.log(ExactJson.stringify(transition));
  }

  async waitForTerminal(inspect) {
    for (;;) {
      const current = await inspect();
      if (current.status === 'succeeded') return current;
      if (current.status === 'failed') throw new Error('Execution failed with code ' + current.error_code);
      await setTimeout(100, undefined, { signal: this.options.signal });
    }
  }

  static async main() {
    const [command, ...args] = process.argv.slice(2);
    try {
      const example = ClientExample.create();
      if (command === 'register') await example.registerSumContracts();
      else if (command === 'run') await example.runSumOperations();
      else if (command === 'resume') await example.resumeTask(...args);
      else throw new Error('Use register, run, or resume TASK_ID SUSPENSION_ID true');
    } catch (error) {
      if (error instanceof APIError) console.error('Engine API rejected the request', error.status, error.code, error.diagnostics);
      else if (error instanceof TransportError) console.error(error.message, error.diagnostics);
      else console.error(error instanceof Error ? error.message : 'Example failed');
      process.exitCode = 1;
    }
  }
}

await ClientExample.main();
