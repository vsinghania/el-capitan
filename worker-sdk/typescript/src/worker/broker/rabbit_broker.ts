import { connect } from 'amqplib';
import type { Channel, ChannelModel, ConsumeMessage } from 'amqplib';
import { ConfigurationError } from '../../common/errors.js';
import { taskReadyTopology as topology } from '../../protocol/amqp-models.gen.js';
import type { BrokerInterface, BrokerSession, BrokerSubscriptionRequest, WorkerDelivery, WorkerSubscription } from './broker_interface.js';

export class RabbitBroker implements BrokerInterface {
  readonly #broker_url: string;

  private constructor(broker_url: string) {
    this.#broker_url = broker_url;
  }

  static create(broker_url: string): RabbitBroker {
    try {
      if (typeof broker_url !== 'string' || /[\s\\#]/u.test(broker_url) || !/^amqps?:\/\/[^/]+/.test(broker_url)) {
        throw new TypeError();
      }
      const url = new URL(broker_url);
      if (!url.hostname || url.port === '0') throw new TypeError();
      for (const part of [url.username, url.password, url.pathname]) decodeURIComponent(part);
      const heartbeat = url.searchParams.get('heartbeat');
      if (heartbeat === null) url.searchParams.set('heartbeat', '10');
      else if (!/^\d{1,5}$/.test(heartbeat) || Number(heartbeat) > 65535) throw new TypeError();
      return new RabbitBroker(url.href);
    } catch {
      throw new ConfigurationError('A valid AMQP or AMQPS broker URL is required');
    }
  }

  async open(request: BrokerSubscriptionRequest): Promise<BrokerSession> {
    const socket = new AbortController();
    const interrupt = () => socket.abort();
    const timer = setTimeout(interrupt, 5000);
    request.signal.addEventListener('abort', interrupt, { once: true });
    let session: RabbitSession | undefined;
    try {
      request.signal.throwIfAborted();
      // Keep the socket signal after setup so stalled AMQP RPCs can be
      // interrupted even when the broker never answers a close handshake.
      const socket_options = { timeout: 5000, signal: socket.signal, rejectUnauthorized: true };
      const connection = await connect(this.#broker_url, socket_options);
      session = new RabbitSession(connection, socket);
      socket.signal.throwIfAborted();
      await session.subscribe(request);
      socket.signal.throwIfAborted();
      return session;
    } catch {
      if (session !== undefined) await session.close(false, 1);
      else socket.abort();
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
    const channel = await this.connection.createChannel();
    this.channel = channel;
    channel.on('error', this.interrupt);
    channel.on('close', this.interrupt);
    await channel.prefetch(request.prefetch, false);

    const quarantine = topology.quarantineQueue.replace('{tenant_id}', request.tenant_id);
    const exchange = topology.deadLetterExchange.replace('{tenant_id}', request.tenant_id);
    await channel.assertExchange(exchange, topology.deadLetterExchangeType, { durable: true });
    await channel.assertQueue(quarantine, { durable: true, arguments: { 'x-queue-type': topology.quorumQueueType } });
    await channel.bindQueue(quarantine, exchange, quarantine);
    const buffered: WorkerDelivery[] = [];
    let ready = false;
    for (const subscription of request.subscriptions) {
      await channel.assertQueue(subscription.queue, {
        durable: true,
        arguments: {
          'x-queue-type': topology.quorumQueueType,
          'x-delivery-limit': topology.deliveryLimit,
          'x-dead-letter-exchange': exchange,
          'x-dead-letter-routing-key': quarantine,
          'x-overflow': topology.overflow,
          'x-dead-letter-strategy': topology.deadLetterStrategy
        }
      });
      await channel.consume(subscription.queue, message => {
        if (message === null) {
          this.interrupt();
          return;
        }
        if (this.signal.aborted || request.signal.aborted) return;
        const delivery = this.delivery(channel, subscription, message);
        if (ready) request.onDelivery(delivery);
        else buffered.push(delivery);
      }, { noAck: false, consumerTag: subscription.queue });
      this.consumer_tags.push(subscription.queue);
    }
    if (!this.signal.aborted && !request.signal.aborted) {
      ready = true;
      for (const delivery of buffered) request.onDelivery(delivery);
    }
    buffered.length = 0;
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
        for (const tag of this.consumer_tags) await this.channel.cancel(tag);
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

  private delivery(channel: Channel, subscription: WorkerSubscription, message: ConsumeMessage): WorkerDelivery {
    return {
      subscription, session: this.signal, body: message.content,
      content_type: message.properties.contentType,
      message_id: message.properties.messageId,
      routing_key: message.fields.routingKey,
      acknowledge: () => this.settle(() => channel.ack(message)),
      reject: requeue => this.settle(() => channel.reject(message, requeue))
    };
  }

  private settle(operation: () => void): void {
    if (!this.settling) throw new Error('AMQP delivery session closed');
    try {
      operation();
    } catch {
      this.interrupt();
      throw new Error('AMQP delivery settlement failed');
    }
  }
}
