import nodemailer from "nodemailer";
import type { Config } from "./config.ts";

export interface Delivery {
  notification_id: string;
  tenant_id: string;
  database: string;
  channel: "email" | "sms" | "push";
  not_before: string | null;
  to: { name: string; email?: string; phone?: string };
  subject: string;
  body: string;
  link: string | null;
}

/** Trying again cannot help: a bad address, or a message the provider refuses. */
export class Refused extends Error {}

/** Why a message was not sent and never will be. */
export type Skipped = { skipped: string };

export type Send = (delivery: Delivery) => Promise<Skipped | undefined>;

/** One recipient and nothing else: no list, display name or line break. */
const EMAIL = /^[^\s@<>()[\],;:"\\]+@[^\s@<>()[\],;:"\\]+$/;
/** As core-api stores a phone number. */
const PHONE = /^\+[1-9][0-9]{6,14}$/;

export function createSender(config: Pick<Config, "smtpUrl" | "mailFrom" | "sms">): Send {
  const url = new URL(config.smtpUrl);
  const secure = url.protocol === "smtps:";
  const mail = nodemailer.createTransport({
    host: url.hostname,
    port: Number(url.port || (secure ? 465 : 587)),
    secure,
    // A password never goes over an unencrypted connection.
    requireTLS: url.username !== "",
    auth: url.username
      ? { user: decodeURIComponent(url.username), pass: decodeURIComponent(url.password) }
      : undefined,
    connectionTimeout: 5000,
    greetingTimeout: 5000,
    socketTimeout: 10_000,
  });

  return async (delivery) => {
    const text = delivery.link ? `${delivery.body}\n\n${delivery.link}` : delivery.body;

    if (delivery.channel === "email") {
      if (!delivery.to.email) return { skipped: "No email address." };
      if (!EMAIL.test(delivery.to.email)) throw new Refused("Not a single email address.");
      try {
        await mail.sendMail({
          from: config.mailFrom,
          // As an object, so a name cannot add a second address.
          to: { name: delivery.to.name, address: delivery.to.email },
          subject: delivery.subject,
          text,
          // The same each attempt, so a mail system can tell a repeat.
          messageId: `<${delivery.notification_id}@coderstuff>`,
        });
      } catch (error) {
        const { responseCode = 0, command = "" } = error as {
          responseCode?: number;
          command?: string;
        };
        // 5xx to the recipient or the message is final; to a sign-in it is our setting, which gets fixed.
        if (responseCode >= 500 && (command.startsWith("RCPT") || command === "DATA")) {
          throw new Refused((error as Error).message);
        }
        throw error;
      }
      return undefined;
    }

    if (delivery.channel === "sms") {
      if (config.sms === null) return { skipped: "No SMS provider is set up." };
      if (!delivery.to.phone) return { skipped: "No phone number." };
      if (!PHONE.test(delivery.to.phone)) throw new Refused("Not a phone number.");
      const response = await fetch(config.sms.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${config.sms.token}`,
          "Idempotency-Key": delivery.notification_id,
        },
        body: JSON.stringify({ to: delivery.to.phone, message: text }),
        signal: AbortSignal.timeout(10_000),
        // A followed redirect would become a GET, and its 200 would read as sent.
        redirect: "error",
      });
      await response.body?.cancel();
      if (response.ok) return undefined;
      const message = `The SMS gateway answered ${response.status}.`;
      // A wrong token or too many requests passes; a message it will not take does not.
      if (response.status === 400 || response.status === 422) throw new Refused(message);
      throw new Error(message);
    }

    return { skipped: "No devices are registered." };
  };
}
