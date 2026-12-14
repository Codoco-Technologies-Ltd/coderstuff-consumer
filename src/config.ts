export interface Config {
  rabbitmqUrl: string;
  holdMs: number[];
  database: { host: string; port: number; user: string; password: string };
  smtpUrl: string;
  mailFrom: string;
  sms: { url: string; token: string } | null;
}

/** Read once at start, so a missing setting stops the service there and not at the first message. */
export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const required = (name: string): string => {
    const value = env[name];
    if (!value) throw new Error(`${name} is not set.`);
    return value;
  };
  const holdMs = (env.HOLD_MS || "60000,600000,3600000").split(",").map(Number);
  if (!holdMs.every((ms, i) => Number.isInteger(ms) && ms > (holdMs[i - 1] ?? 0))) {
    throw new Error("HOLD_MS must be whole numbers, shortest first.");
  }

  return {
    rabbitmqUrl: required("RABBITMQ_URL"),
    holdMs,
    database: {
      host: required("DB_HOST"),
      port: Number(env.DB_PORT ?? 5432),
      user: required("DB_USERNAME"),
      password: required("DB_PASSWORD"),
    },
    smtpUrl: required("SMTP_URL"),
    mailFrom: required("MAIL_FROM"),
    sms: env.SMS_URL ? { url: env.SMS_URL, token: required("SMS_TOKEN") } : null,
  };
}
