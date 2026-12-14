import {
  Controller,
  Get,
  Inject,
  Logger,
  Module,
  ServiceUnavailableException,
} from "@nestjs/common";
import { Broker } from "./broker.ts";
import { loadConfig, type Config } from "./config.ts";
import { TenantDatabases } from "./db.ts";
import { handle } from "./handler.ts";
import { createSender } from "./send.ts";

@Controller()
export class HealthController {
  private readonly broker: Broker;

  constructor(@Inject(Broker) broker: Broker) {
    this.broker = broker;
  }

  @Get("health")
  live() {
    return { status: "ok" };
  }

  @Get("ready")
  ready() {
    if (!this.broker.connected)
      throw new ServiceUnavailableException("The broker is not connected.");
    return { status: "ok" };
  }
}

/** Starts and stops what the messages flow through, with the application. */
function broker(config: Config) {
  const logger = new Logger("Deliveries");
  const databases = new TenantDatabases(config.database);
  const send = createSender(config);
  const log = (message: string) => logger.warn(message);
  const broker = new Broker({
    url: config.rabbitmqUrl,
    holdMs: config.holdMs,
    handle: (delivery, failures) =>
      handle(delivery, failures, { databases, send, holdMs: config.holdMs, log }),
    log,
    // Docker starts it again, which connects afresh.
    onLost: () => {
      logger.error("Lost the broker.");
      process.exit(1);
    },
  });

  return Object.assign(broker, {
    onApplicationBootstrap: () => broker.start(),
    onApplicationShutdown: async () => {
      await broker.stop();
      await databases.close();
    },
  });
}

@Module({
  controllers: [HealthController],
  providers: [{ provide: Broker, useFactory: () => broker(loadConfig()) }],
})
export class AppModule {}
