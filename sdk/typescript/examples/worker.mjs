import { ConfigurationError, ElCapitanClient, ElCapitanWorker, PermanentTaskError, Sha256Handler,
  WorkerAuthenticationError, WorkerOutcome } from 'el-capitan-sdk';

/** Receives its dependencies through the constructor. */
class ProcessHandler {
  definition = { name: 'example.process', version: 1n };
  #approval_policy;

  constructor(approval_policy) {
    this.#approval_policy = approval_policy;
  }

  async execute(task, signal) {
    if (task.pending_resume !== undefined) {
      const { input } = task.pending_resume;
      await task.checkpoint({ state: { approved: input }, consume_resume_input: true }, signal);
      return WorkerOutcome.success({ approved: input });
    }
    const input = task.input;
    if (input === null || typeof input !== 'object' || !('mode' in input)) {
      throw new PermanentTaskError('The example requires a mode');
    }
    switch (input.mode) {
      case 'retry':
        if (task.failure_count === 0) throw new Error('Simulated transient application failure');
        return WorkerOutcome.success({ recovered: true });
      case 'reject':
        throw new PermanentTaskError('The example rejected the request');
      case 'checkpoint':
        await task.checkpoint({ state: { step: 'prepared' } }, signal);
        return WorkerOutcome.success({ prepared: true });
      case 'approve':
        return WorkerOutcome.suspend({
          checkpoint: { step: 'awaiting_approval' }, request: { question: this.#approval_policy.question },
          resume_input_schema: { type: 'boolean' }, timeout_ms: this.#approval_policy.timeout_ms
        });
      default:
        return WorkerOutcome.success(input);
    }
  }
}

/** One class serves several versions of a contract, with one instance for each. */
class EchoHandler {
  constructor(version) {
    this.definition = { name: 'example.echo', version };
  }

  execute(task) {
    return WorkerOutcome.success(task.input);
  }
}

class WorkerExample {
  static async register(endpoint, api_key) {
    const client = ElCapitanClient.create({ endpoint, api_key });
    for (const [name, expected_version, input_schema] of [
      ['example.process', 1n, { type: 'object' }],
      ['example.echo', 1n, { type: 'object' }],
      ['example.echo', 2n, true]
    ]) {
      const { version } = await client.task_definitions.register({
        idempotency_key: name + ':v' + expected_version,
        name, input_schema, output_schema: true,
        checkpoint_schema: true, suspension: { request_schema: true, resume_input_schema: true }
      });
      if (version.version !== expected_version) {
        throw new ConfigurationError('The example requires its original task definition versions');
      }
      console.log('Registered', version.name, version.version.toString());
    }
  }

  static async main() {
    const endpoint = process.env.WORKFLOW_SERVICE_URL ?? 'http://127.0.0.1:8080';
    const api_key = process.env.WORKFLOW_API_KEY;
    const mode = process.argv[2] ?? 'run';
    if (mode === 'register') {
      await WorkerExample.register(endpoint, api_key);
      return;
    }

    const handlers = mode === 'sha256' ? [new Sha256Handler()] : [
      new ProcessHandler({ question: 'Proceed?', timeout_ms: 60_000 }),
      new EchoHandler(1n),
      new EchoHandler(2n)
    ];
    const worker = ElCapitanWorker.create({
      endpoint, api_key, broker_url: process.env.BROKER_URL,
      worker_id: process.env.WORKER_ID ?? 'node-example', concurrency_per_subscription: 2, handlers,
      logger: { warn: (fields, event) => console.error(event, fields) }
    });
    const stop = new AbortController();
    const shutdown = () => stop.abort();
    process.on('SIGTERM', shutdown);
    process.on('SIGINT', shutdown);
    try {
      await worker.run(stop.signal);
    } finally {
      process.off('SIGTERM', shutdown);
      process.off('SIGINT', shutdown);
    }
  }
}

try {
  await WorkerExample.main();
} catch (error) {
  console.error(error instanceof WorkerAuthenticationError
    ? 'Worker credentials were rejected. Provision a new key and restart the example.'
    : error instanceof Error ? error.message : 'Worker example failed');
  process.exitCode = 1;
}
