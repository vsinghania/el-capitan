import { existsSync } from 'node:fs';
import { setTimeout } from 'node:timers/promises';
import {
  CheckpointUncertainError, ElCapitanClient, ElCapitanWorker, PermanentTaskError, Sha256Handler,
  WorkerAuthenticationError, WorkerOutcome
} from 'el-capitan-sdk';

const options = {
  endpoint: process.env.SDK_ENDPOINT, api_key: process.env.SDK_API_KEY,
  broker_url: process.env.SDK_BROKER_URL, worker_id: process.env.SDK_WORKER_ID,
  shutdown_drain_ms: 150, concurrency_per_subscription: Number(process.env.SDK_CONCURRENCY ?? 1)
};
const definition = { name: 'phase3.interop', version: 1n };

class InteropHandler {
  definition = definition;
  #label;

  constructor(label, expected_content_hash) {
    this.#label = label;
    this.expected_content_hash = expected_content_hash;
  }

  async execute(task, signal) {
    const input = task.input;
    if (task.pending_resume) {
      await task.checkpoint({
        state: { recovered: task.checkpoint_state, input: task.pending_resume.input },
        consume_resume_input: true
      }, signal);
      return WorkerOutcome.success({ resumed: task.pending_resume.input, checkpoint: task.checkpoint_state });
    }
    switch (input.action) {
      case 'checkpoint_hold':
        await Promise.all([
          task.checkpoint({ state: { recovery: 'first' } }, signal),
          task.checkpoint({ state: { recovery: 'second' } }, signal)
        ]);
        return await new Promise(() => {});
      case 'checkpoint_uncertain':
        try {
          await task.checkpoint({ state: { recovery: 'committed' } }, signal);
          throw new PermanentTaskError('expected checkpoint uncertainty');
        } catch (error) {
          if (!(error instanceof CheckpointUncertainError)) throw error;
        }
        return WorkerOutcome.success({ uncertainty: 'confirmed' });
      case 'checkpoint':
        await task.checkpoint({ state: { recovery: 'written' } }, signal);
        return WorkerOutcome.success({ echoed: input.payload });
      case 'suspend':
        return WorkerOutcome.suspend({ checkpoint: { suspended: 'typescript' }, request: { approve: true } });
      case 'dependency':
        return WorkerOutcome.success({ dependency: this.#label });
      case 'permanent':
        throw new PermanentTaskError('private exception details');
      case 'retry':
        if (task.failure_count === 0) throw new Error('private retryable exception');
        return WorkerOutcome.success({ retried: true });
      case 'task_timeout':
        signal.addEventListener('abort', () => process.stdout.write('task timeout signal received\n'), { once: true });
        await setTimeout(30000, undefined, { signal });
        return WorkerOutcome.success({ late: true });
      case 'delay':
        await setTimeout(input.delay_ms, undefined, { signal });
        return WorkerOutcome.success({ delayed: true });
      case 'gate':
        while (!existsSync(input.path)) await setTimeout(20, undefined, { signal });
        return WorkerOutcome.success({ released: true });
      case 'uncooperative':
        if (task.fencing_token >= 3n) return WorkerOutcome.success({ recovered: true });
        return await new Promise(() => {});
      case 'block':
        if (task.fencing_token === 1n) {
          for (const end = performance.now() + input.delay_ms; performance.now() < end;) {}
          return WorkerOutcome.success({ late: true });
        }
        return WorkerOutcome.success({ recovered: true });
      default:
        return WorkerOutcome.success({ echoed: input.payload });
    }
  }
}

async function runWorker() {
  const stop = new AbortController();
  process.once('SIGTERM', () => stop.abort());
  const logger = {
    info: (_fields, event) => process.stdout.write(event + '\n'),
    warn: (_fields, event) => process.stdout.write(event + '\n')
  };
  const count = Number(process.env.SDK_WORKER_COUNT ?? 1);
  const workers = Array.from({ length: count }, (_, index) => ElCapitanWorker.create({
    ...options, worker_id: count === 1 ? options.worker_id : options.worker_id + '-' + (index + 1),
    logger, handlers: [new InteropHandler('injected', process.env.SDK_CONTENT_HASH), new Sha256Handler()]
  }));
  try {
    await Promise.all(workers.map(worker => worker.run(stop.signal)));
  } catch (error) {
    if (error instanceof WorkerAuthenticationError) {
      process.stdout.write('authentication rejected\n');
      return;
    }
    throw error;
  }
}

async function submitTask(key, action) {
  const client = ElCapitanClient.create(options);
  const { task } = await client.tasks.submit({ idempotency_key: key, definition, input: { action } });
  process.stdout.write(task.id);
}

const [mode, key, action] = process.argv.slice(2);
if (mode === 'submit') await submitTask(key, action);
else await runWorker();
