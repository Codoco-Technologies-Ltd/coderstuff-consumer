import type { TenantDatabases } from "./db.ts";
import { Refused, type Delivery, type Send } from "./send.ts";

/** A message that will never be readable: it goes straight to the dead letters. */
export class InvalidMessage extends Error {}

const ATTEMPTS = 5;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const CHANNELS = ["email", "sms", "push"];

export function parse(content: Buffer): Delivery {
  let message: Partial<Delivery> | null;
  try {
    message = JSON.parse(content.toString("utf8")) as Partial<Delivery> | null;
  } catch {
    throw new InvalidMessage("Not JSON.");
  }
  const text = (value: unknown): value is string => typeof value === "string";
  if (
    !text(message?.notification_id) ||
    !UUID.test(message.notification_id) ||
    !text(message.tenant_id) ||
    !text(message.database) ||
    !/^t_[0-9a-f]{32}$/.test(message.database) ||
    !CHANNELS.includes(message.channel!) ||
    !text(message.to?.name) ||
    !text(message.subject) ||
    !text(message.body) ||
    // It goes into the message as something to click.
    (message.link != null && !(text(message.link) && /^https?:\/\/\S+$/.test(message.link))) ||
    (message.not_before != null && Number.isNaN(Date.parse(message.not_before)))
  ) {
    throw new InvalidMessage("Not a delivery message.");
  }

  return message as Delivery;
}

/** What to do with the message now. `wait` puts it aside for that long; `dead` keeps it for a person to look at. */
export type Outcome = { done: true } | { wait: number; failed: boolean } | { dead: true };

export interface Dependencies {
  databases: TenantDatabases;
  send: Send;
  holdMs: number[];
  now?: () => number;
  log?: (message: string) => void;
}

/** Addresses and numbers in a provider's words stay out of the database and the logs. */
export function scrub(reason: string): string {
  return reason
    .replace(/[^\s<>"]+@[^\s<>"]+/g, "[address]")
    .replace(/\+?\d[\d\s-]{6,}\d/g, "[number]")
    .slice(0, 500);
}

/**
 * `failures` is how many tries have failed before. A message already sent, skipped or given up on is left alone, so a
 * repeat does nothing. A crash between sending and recording sends once more.
 */
export async function handle(
  delivery: Delivery,
  failures: number,
  { databases, send, holdMs, now = Date.now, log }: Dependencies,
): Promise<Outcome> {
  const early = delivery.not_before ? Date.parse(delivery.not_before) - now() : 0;
  if (early > 0) {
    // The longest wait that does not overshoot; under the shortest it is delivered a little late.
    return { wait: holdMs.findLast((ms) => ms <= early) ?? holdMs[0], failed: false };
  }

  let pool;
  try {
    pool = await databases.get(delivery.database);
  } catch (error) {
    // 3D000: no such database. The company is gone, so waiting cannot help.
    if ((error as { code?: string }).code !== "3D000") throw error;
    log?.(`Delivery ${delivery.notification_id}: company ${delivery.tenant_id} has no database.`);
    return { dead: true };
  }
  const id = delivery.notification_id;
  // Claimed, so that two copies of a message are not sent side by side. A claim left by a crash lapses.
  const claim = await pool.query(
    `INSERT INTO consumer.deliveries AS d (notification_id, channel, status) VALUES ($1, $2, 'sending')
     ON CONFLICT (notification_id) DO UPDATE SET status = 'sending', updated_at = now()
     WHERE d.status = 'retrying' OR (d.status = 'sending' AND d.updated_at < now() - interval '2 minutes')
     RETURNING notification_id`,
    [id, delivery.channel],
  );

  if (claim.rowCount === 0) {
    const found = await pool.query<{ status: string }>(
      "SELECT status FROM consumer.deliveries WHERE notification_id = $1",
      [id],
    );
    // Someone else is sending it: look again later.
    return found.rows[0]?.status === "sending"
      ? { wait: holdMs[0], failed: false }
      : { done: true };
  }

  const record = (status: string, error: string | null) =>
    pool.query(
      `UPDATE consumer.deliveries SET status = $2::varchar, error = $3, updated_at = now(),
         attempts = attempts + CASE WHEN $2::varchar = 'skipped' THEN 0 ELSE 1 END,
         sent_at = CASE WHEN $2::varchar = 'sent' THEN now() END
       WHERE notification_id = $1`,
      [id, status, error],
    );

  let skipped: string | null;
  try {
    skipped = (await send(delivery))?.skipped ?? null;
  } catch (error) {
    const reason = scrub(error instanceof Error ? error.message : String(error));
    const last = error instanceof Refused || failures + 1 >= ATTEMPTS;
    await record(last ? "failed" : "retrying", reason);
    log?.(
      `Delivery ${id} of company ${delivery.tenant_id} failed (attempt ${failures + 1}): ${reason}`,
    );

    return last
      ? { dead: true }
      : { wait: holdMs[Math.min(failures, holdMs.length - 1)], failed: true };
  }

  // Outside the try: a database that cannot record a sent message must not read as a failed send.
  await record(skipped === null ? "sent" : "skipped", skipped);

  return { done: true };
}
