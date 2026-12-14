import { setTimeout as sleep } from "node:timers/promises";
import amqp, { type ChannelModel, type ConfirmChannel, type ConsumeMessage } from "amqplib";
import { InvalidMessage, parse, type Outcome } from "./handler.ts";
import type { Delivery } from "./send.ts";

export const CHANNELS = ["email", "sms", "push"] as const;
export const DEAD = "consumer.dead";
export const hold = (ms: number) => `consumer.hold.${ms}`;

export interface Options {
  url: string;
  holdMs: number[];
  handle: (delivery: Delivery, failures: number) => Promise<Outcome>;
  /** The connection is gone for good: the process should end and be started again. */
  onLost?: () => void;
  log?: (message: string) => void;
}

/**
 * Reads the delivery queues. A message that has to wait goes to a queue without readers that hands it back to
 * exchange `deliveries` under its channel when the time is up.
 */
export class Broker {
  private readonly options: Options;
  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private tags: string[] = [];
  private readonly inHand = new Set<Promise<void>>();

  constructor(options: Options) {
    this.options = options;
  }

  get connected(): boolean {
    return this.channel !== null;
  }

  async start(): Promise<void> {
    const connection = await amqp.connect(this.options.url, { timeout: 5000 });
    this.connection = connection;
    connection.on("error", () => {});
    connection.on("close", () => this.lost());

    const channel = await connection.createConfirmChannel();
    channel.on("error", (error: Error) => this.options.log?.(`Broker channel: ${error.message}`));
    channel.on("close", () => this.lost());

    // As the notification service declares them.
    await channel.assertExchange("deliveries", "direct", { durable: true });
    for (const name of CHANNELS) {
      await channel.assertQueue(`deliveries.${name}`, { durable: true });
      await channel.bindQueue(`deliveries.${name}`, "deliveries", name);
    }
    for (const ms of this.options.holdMs) {
      // A fanout in front keeps the channel as the routing key, which the way back needs.
      await channel.assertExchange(hold(ms), "fanout", { durable: true });
      await channel.assertQueue(hold(ms), {
        durable: true,
        messageTtl: ms,
        deadLetterExchange: "deliveries",
      });
      await channel.bindQueue(hold(ms), hold(ms), "");
    }
    await channel.assertQueue(DEAD, { durable: true });

    // Per queue, so a slow channel does not hold back the others.
    await channel.prefetch(5);
    this.channel = channel;
    for (const name of CHANNELS) {
      const { consumerTag } = await channel.consume(`deliveries.${name}`, (message) => {
        // Null means the broker cancelled us, such as when the queue is deleted.
        if (message === null) return this.lost();
        const work = this.receive(channel, name, message);
        this.inHand.add(work);
        void work.finally(() => this.inHand.delete(work));
      });
      this.tags.push(consumerTag);
    }
  }

  /** Takes no more, finishes what is in hand so nothing is sent twice, then closes. */
  async stop(): Promise<void> {
    const { connection, channel } = this;
    this.connection = this.channel = null;
    const tags = this.tags.splice(0);
    await Promise.allSettled(tags.map((tag) => channel?.cancel(tag)));
    // shortcut: at most 8 s, under Docker's 10 s grace; a slower send may go out again.
    await Promise.race([Promise.allSettled(this.inHand), sleep(8000, undefined, { ref: false })]);
    // The channel first: that sends the last acknowledgements before the connection goes.
    await channel?.close().catch(() => {});
    await connection?.close().catch(() => {});
  }

  private lost(): void {
    if (this.connection === null) return;
    void this.stop();
    this.options.onLost?.();
  }

  private async receive(channel: ConfirmChannel, name: string, message: ConsumeMessage) {
    const failures = Number(message.properties.headers?.["x-attempts"] ?? 0);
    try {
      let outcome: Outcome;
      try {
        outcome = await this.options.handle(parse(message.content), failures);
      } catch (error) {
        // Not the provider: an unreadable message, or the database is away. The body can name people.
        this.options.log?.(
          `Message ${String(message.properties.messageId)} not handled: ${(error as Error).message}`,
        );
        // Waits, without counting against it, until the database is back.
        outcome =
          error instanceof InvalidMessage
            ? { dead: true }
            : { wait: this.options.holdMs[0], failed: false };
      }

      if ("dead" in outcome) {
        await this.publish(channel, "", DEAD, message, failures + 1);
      } else if ("wait" in outcome) {
        const next = outcome.failed ? failures + 1 : failures;
        await this.publish(channel, hold(outcome.wait), name, message, next);
      }
      channel.ack(message);
    } catch (error) {
      // Could not even put it aside: the broker keeps it, if the channel still lives.
      this.options.log?.(`Message left on the queue: ${(error as Error).message}`);
      // Not at once: it would be tried again, and perhaps sent, in a tight loop.
      await sleep(this.options.holdMs[0]);
      try {
        channel.nack(message, false, true);
      } catch {
        // Closed: unacknowledged messages return to the queue by themselves.
      }
    }
  }

  private publish(
    channel: ConfirmChannel,
    exchange: string,
    key: string,
    message: ConsumeMessage,
    attempts: number,
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("The broker did not confirm.")), 5000);
      channel.publish(
        exchange,
        key,
        message.content,
        {
          persistent: true,
          contentType: "application/json",
          messageId: message.properties.messageId as string | undefined,
          headers: { "x-attempts": attempts },
        },
        (error) => {
          clearTimeout(timer);
          error ? reject(new Error("The broker refused a message.")) : resolve();
        },
      );
    });
  }
}
