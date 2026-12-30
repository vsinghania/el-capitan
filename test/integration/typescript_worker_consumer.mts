import {
  ElCapitanWorker, Sha256Handler, WorkerOutcome,
  type DefinitionReference, type HandlerOutcome, type TaskHandler, type WorkerOptions, type WorkerTask
} from 'el-capitan-sdk';

class RevisionHandler implements TaskHandler {
  readonly definition: DefinitionReference = { name: 'consumer.echo', version: 1n };

  async execute(task: WorkerTask, signal: AbortSignal): Promise<HandlerOutcome> {
    await task.checkpoint({ state: task.input }, signal);
    const revision: bigint = task.checkpoint_revision;
    return WorkerOutcome.success({ revision: revision.toString() });
  }
}

class PrefixHandler implements TaskHandler {
  readonly #prefix: string;

  constructor(readonly definition: DefinitionReference, prefix: string) {
    this.#prefix = prefix;
  }

  execute(task: WorkerTask): HandlerOutcome {
    return WorkerOutcome.success(this.#prefix + String(task.input));
  }
}

const options: WorkerOptions = {
  endpoint: 'https://localhost:8000', api_key: 'test-key', broker_url: 'amqps://localhost',
  worker_id: 'typed-consumer', handlers: [
    new RevisionHandler(),
    new PrefixHandler({ name: 'consumer.prefix', version: 1n }, 'first:'),
    new PrefixHandler({ name: 'consumer.prefix', version: 2n }, 'second:'),
    new Sha256Handler()
  ]
};
void ElCapitanWorker.create(options);
