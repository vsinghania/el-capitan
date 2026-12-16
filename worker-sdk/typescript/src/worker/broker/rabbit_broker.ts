import { connect } from 'amqplib';
import type { Channel, ChannelModel, ConsumeMessage } from 'amqplib';
import { ConfigurationError } from '../../common/errors.js';
import { taskReadyTopology as topology } from '../../protocol/amqp-models.gen.js';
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

interface SubscriptionIntake {
  readonly request: BrokerSubscriptionRequest;
  readonly buffered: WorkerDelivery[];
  ready: boolean;
}

export class RabbitBroker implements BrokerInterface {
  readonly #broker_url: string;

  private constructor(broker_url: string) {
    this.#broker_url = broker_url;
  }

  static create(broker_url: string): RabbitBroker {
    try {
      return new RabbitBroker(this.normalizeBrokerUrl(broker_url));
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
    const socket = new AbortController();
    const interrupt = () => socket.abort();
    const timer = setTimeout(interrupt, CONNECTION_TIMEOUT_MS);
    request.signal.addEventListener('abort', interrupt, { once: true });
    let session: RabbitSession | undefined;
    try {
      request.signal.throwIfAborted();
      // Keep the socket signal after setup so stalled AMQP RPCs can be
      // interrupted even when the broker never answers a close handshake.
      const socket_options = {
        timeout: CONNECTION_TIMEOUT_MS,
        signal: socket.signal,
        rejectUnauthorized: true
      };
      const connection = await connect(this.#broker_url, socket_options);
      session = new RabbitSession(connection, socket);
      socket.signal.throwIfAborted();
      await session.subscribe(request);
      socket.signal.throwIfAborted();
      return session;
    } catch {
      if (session !== undefined) {
        await session.close(false, 1);
      } else {
        socket.abort();
      }
      throw new Error('AMQP subscription setup failed');
    } finally {
      clearTimeout(timer);
      request.signal.removeEventListener('abort', interrupt);
    }
  }
}

class RabbitSession implements BrokerSession {
  readonly #closed = new AbortController();
  private channel: Channel | undefined;
  private settling = true;
  private closing: Promise<void> | undefined;
  private readonly consumer_tags: string[] = [];

  constructor(private readonly connection: ChannelModel, private readonly socket: AbortController) {
    connection.on('error', this.interrupt);
    connection.on('close', this.interrupt);
  }

  get signal(): AbortSignal {
    return this.#closed.signal;
  }

  async subscribe(request: BrokerSubscriptionRequest): Promise<void> {
    const channel = await this.openSubscriptionChannel(request.prefetch);
    const dead_letter = await this.declareDeadLetterTopology(channel, request.tenant_id);
    const intake: SubscriptionIntake = { request, buffered: [], ready: false };

    for (const subscription of request.subscriptions) {
      await this.declareReadyQueue(channel, subscription.queue, dead_letter);
      await channel.consume(
        subscription.queue,
        message => this.receiveDelivery(channel, subscription, message, intake),
        { noAck: false, consumerTag: subscription.queue }
      );
      this.consumer_tags.push(subscription.queue);
    }

    if (!this.signal.aborted && !intake.request.signal.aborted) {
      intake.ready = true;
      for (const delivery of intake.buffered) {
        intake.request.on_delivery(delivery);
      }
    }
    intake.buffered.length = 0;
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
    const quarantine = topology.quarantineQueue.replace('{tenant_id}', tenant_id);
    const exchange = topology.deadLetterExchange.replace('{tenant_id}', tenant_id);
    await channel.assertExchange(exchange, topology.deadLetterExchangeType, { durable: true });
    await channel.assertQueue(
      quarantine,
      {
        durable: true,
        arguments: { 'x-queue-type': topology.quorumQueueType }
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
          'x-queue-type': topology.quorumQueueType,
          'x-delivery-limit': topology.deliveryLimit,
          'x-dead-letter-exchange': dead_letter.exchange,
          'x-dead-letter-routing-key': dead_letter.quarantine,
          'x-overflow': topology.overflow,
          'x-dead-letter-strategy': topology.deadLetterStrategy
        }
      }
    );
  }

  private receiveDelivery(
    channel: Channel,
    subscription: WorkerSubscription,
    message: ConsumeMessage | null,
    intake: SubscriptionIntake
  ): void {
    if (message === null) {
      this.interrupt();
      return;
    }
    if (this.signal.aborted || intake.request.signal.aborted) {
      return;
    }

    const delivery = this.createDelivery(channel, subscription, message);
    if (intake.ready) {
      intake.request.on_delivery(delivery);
    } else {
      intake.buffered.push(delivery);
    }
  }

  close(return_outstanding: boolean, timeout_ms: number): Promise<void> {
    this.closing ??= this.closeSession(return_outstanding, timeout_ms);
    return this.closing;
  }

  private async closeSession(return_outstanding: boolean, timeout_ms: number): Promise<void> {
    this.interrupt();
    const timer = setTimeout(() => this.socket.abort(), timeout_ms);
    try {
      if (return_outstanding && this.channel !== undefined) {
        for (const tag of this.consumer_tags) {
          await this.channel.cancel(tag);
        }
        this.channel.nackAll(true);
      }
      await this.connection.close();
    } catch {
      // Closing the socket also returns any deliveries left unacknowledged.
    } finally {
      clearTimeout(timer);
      this.socket.abort();
    }
  }

  private readonly interrupt = (): void => {
    this.settling = false;
    this.#closed.abort();
  };

  private createDelivery(
    channel: Channel,
    subscription: WorkerSubscription,
    message: ConsumeMessage
  ): WorkerDelivery {
    return {
      subscription,
      session: this.signal,
      body: message.content,
      content_type: message.properties.contentType,
      message_id: message.properties.messageId,
      routing_key: message.fields.routingKey,
      acknowledge: () => this.settleDelivery(() => channel.ack(message)),
      reject: requeue => this.settleDelivery(() => channel.reject(message, requeue))
    };
  }

  private settleDelivery(operation: () => void): void {
    if (!this.settling) {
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
