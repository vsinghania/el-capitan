import {
  WorkflowWorker, Sha256Handler, WorkerOutcome,
  type WorkerOptions, type WorkerTask, type TaskHandler
} from 'workflow-engine-worker';

const consume: TaskHandler = async (task: WorkerTask) => {
  await task.checkpoint({ state: task.input });
  const revision: bigint = task.checkpoint_revision;
  return WorkerOutcome.success({ revision: revision.toString() });
};

const options: WorkerOptions = {
  endpoint: 'https://localhost:8000', api_key: 'test-key', broker_url: 'amqps://localhost',
  worker_id: 'typed-consumer', handlers: [
    { definition: { name: 'consumer.echo', version: 1n }, handler: consume },
    Sha256Handler.registration()
  ]
};
void WorkflowWorker.create(options);
