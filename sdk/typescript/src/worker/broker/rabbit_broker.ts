import { connect } from 'amqplib';
import type { Channel, ChannelModel, ConsumeMessage } from 'amqplib';
import { ConfigurationError } from '../../common/errors.js';
import { TASK_READY_TOPOLOGY as topology, TaskReady } from './task_ready.js';
import type {
  BrokerInterface,
  BrokerSession,
  BrokerSubscriptionRequest,
  WorkerDelivery,
  WorkerSubscription
} from './broker_interface.js';

const CONNECTION_TIMEOUT_MS = 5000;
const DEFAULT_HEARTBEAT_SECONDS = '10';

interface DeadLetterTopology {
  readonly exchange: string;
  readonly quarantine: string;
}

export class RabbitBroker implements BrokerInterface {
  readonly #broker_url: string;

  private constructor(broker_url: string, private readonly connect_to_broker: typeof connect) {
    this.#broker_url = broker_url;
  }

  static create(broker_url: string, connect_to_broker = connect): RabbitBroker {
    try {
      return new RabbitBroker(this.normalizeBrokerUrl(broker_url), connect_to_broker);
    } catch {
      throw new ConfigurationError('A valid AMQP or AMQPS broker URL is required');
    }
  }

  private static normalizeBrokerUrl(broker_url: string): string {
    if (typeof broker_url !== 'string' || /[\s\\#]/u.test(broker_url) || !/^amqps?:\/\/[^/]+/.test(broker_url)) {
      throw new TypeError();
    }
    const url = new URL(broker_url);
    if (!url.hostname || url.port === '0') {
      throw new TypeError();
    }
    for (const part of [url.username, url.password, url.pathname]) {
      decodeURIComponent(part);
    }
    const heartbeat = url.searchParams.get('heartbeat');
    if (heartbeat === null) {
      url.searchParams.set('heartbeat', DEFAULT_HEARTBEAT_SECONDS);
    } else if (!/^\d{1,5}$/.test(heartbeat) || Number(heartbeat) > 65535) {
      throw new TypeError();
    }
    return url.href;
  }

  async open(request: BrokerSubscriptionRequest): Promise<BrokerSession> {
    const socket_controller = new AbortController();
    const socket_signal = socket_controller.signal;
    const interrupt = () => socket_controller.abort();
    const timer = setTimeout(interrupt, CONNECTION_TIMEOUT_MS);
    let session: RabbitSession | undefined;
    let shutdown_timer: ReturnType<typeof setTimeout> | undefined;
    const stop_setup = () => {
      if (session?.hasConsumers()) {
        // An active consumer can already have a claimed delivery to settle.
        shutdown_timer = setTimeout(interrupt, request.shutdown_drain_ms);
      } else {
        interrupt();
      }
    };
    request.intake_signal.addEventListener('abort', stop_setup, { once: true });
    try {
      request.intake_signal.throwIfAborted();
      // Keep the socket signal after setup so stalled AMQP RPCs can be
      // interrupted even when the broker never answers a close handshake.
      const socket_options = {
        timeout: CONNECTION_TIMEOUT_MS,
        signal: socket_signal,
        rejectUnauthorized: true
      };
      const connection = await this.connect_to_broker(this.#broker_url, socket_options);
      session = new RabbitSession(connection, socket_controller);
      // A consumer can be cancelled while a later subscription RPC is pending.
      session.session_signal.addEventListener('abort', interrupt, { once: true });
      socket_signal.throwIfAborted();
      await session.subscribe(request);
      socket_signal.throwIfAborted();
      return session;
    } catch {
      if (session !== undefined) {
        await session.close(1);
      } else {
        socket_controller.abort();
      }
      throw new Error('AMQP subscription setup failed');
    } finally {
      clearTimeout(timer);
      clearTimeout(shutdown_timer);
      request.intake_signal.removeEventListener('abort', stop_setup);
      session?.session_signal.removeEventListener('abort', interrupt);
    }
  }
}

class RabbitSession implements BrokerSession {
  readonly #session_controller = new AbortController();
  private channel: Channel | undefined;
  private closing: Promise<void> | undefined;
  private readonly consumer_tags: string[] = [];
  private readonly unclaimed: ConsumeMessage[] = [];
  private consumers_stopped = false;

  constructor(
    private readonly connection: ChannelModel,
    private readonly socket_controller: AbortController
  ) {
    connection.on('error', this.interrupt);
    connection.on('close', this.interrupt);
  }

  get session_signal(): AbortSignal {
    return this.#session_controller.signal;
  }

  async subscribe(request: BrokerSubscriptionRequest): Promise<void> {
    const channel = await this.openSubscriptionChannel(request.prefetch);
    const dead_letter = await this.declareDeadLetterTopology(channel, request.tenant_id);
    for (const subscription of request.subscriptions) {
      if (request.intake_signal.aborted) {
        return;
      }
      await this.declareReadyQueue(channel, subscription.queue, dead_letter);
      await channel.consume(
        subscription.queue,
        message => this.receiveDelivery(channel, subscription, message, request),
        { noAck: false, consumerTag: subscription.queue }
      );
      this.consumer_tags.push(subscription.queue);
    }
  }

  private async openSubscriptionChannel(prefetch: number): Promise<Channel> {
    const channel = await this.connection.createChannel();
    this.channel = channel;
    channel.on('error', this.interrupt);
    channel.on('close', this.interrupt);
    await channel.prefetch(prefetch, false);
    return channel;
  }

  private async declareDeadLetterTopology(channel: Channel, tenant_id: string): Promise<DeadLetterTopology> {
    const quarantine = TaskReady.quarantineQueue(tenant_id);
    const exchange = TaskReady.deadLetterExchange(tenant_id);
    await channel.assertExchange(exchange, topology.dead_letter_exchange_type, { durable: true });
    await channel.assertQueue(
      quarantine,
      {
        durable: true,
        arguments: { 'x-queue-type': topology.quorum_queue_type }
      }
    );
    await channel.bindQueue(quarantine, exchange, quarantine);
    return { exchange, quarantine };
  }

  private declareReadyQueue(channel: Channel, queue: string, dead_letter: DeadLetterTopology) {
    return channel.assertQueue(
      queue,
      {
        durable: true,
        arguments: {
          'x-queue-type': topology.quorum_queue_type,
          'x-delivery-limit': topology.delivery_limit,
          'x-dead-letter-exchange': dead_letter.exchange,
          'x-dead-letter-routing-key': dead_letter.quarantine,
          'x-overflow': topology.overflow,
          'x-dead-letter-strategy': topology.dead_letter_strategy
        }
      }
    );
  }

  private receiveDelivery(
    channel: Channel,
    subscription: WorkerSubscription,
    message: ConsumeMessage | null,
    request: BrokerSubscriptionRequest
  ): void {
    if (message === null) {
      this.interrupt();
      return;
    }
    if (this.session_signal.aborted) {
      return;
    }

    request.on_delivery(this.createDelivery(channel, subscription, message));
  }

  hasConsumers(): boolean {
    return this.consumer_tags.length > 0;
  }

  async stopConsumers(timeout_ms: number): Promise<void> {
    if (this.session_signal.aborted || this.channel === undefined) {
      return;
    }
    const timer = setTimeout(() => this.socket_controller.abort(), timeout_ms);
    try {
      for (const tag of this.consumer_tags) {
        await this.channel.cancel(tag);
      }
      this.consumers_stopped = true;
      this.returnUnclaimedDeliveries(this.channel);
    } catch {
      // Losing the session returns every unsettled delivery.
      this.interrupt();
    } finally {
      clearTimeout(timer);
    }
  }

  close(timeout_ms: number): Promise<void> {
    this.closing ??= this.closeSession(timeout_ms);
    return this.closing;
  }

  private async closeSession(timeout_ms: number): Promise<void> {
    this.interrupt();
    const timer = setTimeout(() => this.socket_controller.abort(), timeout_ms);
    try {
      await this.connection.close();
    } catch {
      // Closing the socket also returns any deliveries left unacknowledged.
    } finally {
      clearTimeout(timer);
      this.socket_controller.abort();
    }
  }

  private returnUnclaimed(channel: Channel, message: ConsumeMessage): void {
    if (this.session_signal.aborted) {
      return;
    }
    this.unclaimed.push(message);
    // An active consumer could receive a returned delivery again.
    if (this.consumers_stopped) {
      this.returnUnclaimedDeliveries(channel);
    }
  }

  private returnUnclaimedDeliveries(channel: Channel): void {
    try {
      for (const message of this.unclaimed.splice(0)) {
        // RabbitMQ 4.3 and later do not charge a requeued nack to the delivery limit.
        channel.nack(message, false, true);
      }
    } catch {
      this.interrupt();
    }
  }

  private readonly interrupt = (): void => {
    this.#session_controller.abort();
  };

  private createDelivery(
    channel: Channel,
    subscription: WorkerSubscription,
    message: ConsumeMessage
  ): WorkerDelivery {
    return {
      subscription,
      session_signal: this.session_signal,
      body: message.content,
      content_type: message.properties.contentType,
      message_id: message.properties.messageId,
      routing_key: message.fields.routingKey,
      acknowledge: () => this.settleDelivery(() => channel.ack(message)),
      reject: requeue => this.settleDelivery(() => channel.reject(message, requeue)),
      returnUnclaimed: () => this.returnUnclaimed(channel, message)
    };
  }

  private settleDelivery(operation: () => void): void {
    if (this.session_signal.aborted) {
      throw new Error('AMQP delivery session closed');
    }
    try {
      operation();
    } catch {
      this.interrupt();
      throw new Error('AMQP delivery settlement failed');
    }
  }
}
