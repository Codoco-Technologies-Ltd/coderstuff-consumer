// Against a real PostgreSQL, RabbitMQ and mail catcher (tests/services.sh) and a stand-in SMS gateway.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { after, before, beforeEach, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import amqp, { type ChannelModel, type ConfirmChannel } from "amqplib";
import pg from "pg";
import { Broker, CHANNELS, DEAD, hold } from "./broker.ts";
import { TenantDatabases } from "./db.ts";
import { handle, scrub } from "./handler.ts";
import { createSender, type Delivery } from "./send.ts";

const url = "amqp://coderstuff:localdev@127.0.0.1:5675";
const mail = "http://127.0.0.1:18025/api/v1";
const server = { host: "127.0.0.1", port: 5434, user: "coderstuff", password: "localdev" };
const holdMs = [200, 400];
const database = `t_${randomUUID().replaceAll("-", "")}`;

let gateway = 200;
const texts: { to: string; message: string }[] = [];
const sms = createServer((request, response) => {
  let body = "";
  request.on("data", (chunk) => (body += chunk));
  request.on("end", () => {
    if (gateway === 200) texts.push(JSON.parse(body) as { to: string; message: string });
    response.writeHead(request.headers.authorization === "Bearer secret" ? gateway : 401).end();
  });
});

const databases = new TenantDatabases(server);
let admin: pg.Client;
let connection: ChannelModel;
let channel: ConfirmChannel;
let broker: Broker;

before(async () => {
  admin = new pg.Client({ ...server, database: "postgres" });
  await admin.connect();
  await admin.query(`CREATE DATABASE ${database}`);
  await new Promise<void>((done) => sms.listen(0, "127.0.0.1", done));
  const send = createSender({
    smtpUrl: "smtp://127.0.0.1:11025",
    mailFrom: "CoderStuff <no-reply@coderstuff.test>",
    sms: { url: `http://127.0.0.1:${(sms.address() as { port: number }).port}`, token: "secret" },
  });
  connection = await amqp.connect(url);
  channel = await connection.createConfirmChannel();
  broker = new Broker({
    url,
    holdMs,
    handle: (delivery, failures) => handle(delivery, failures, { databases, send, holdMs }),
  });
  await broker.start();
});

beforeEach(async () => {
  gateway = 200;
  texts.length = 0;
  for (const queue of [
    DEAD,
    ...holdMs.map(hold),
    ...CHANNELS.map((name) => `deliveries.${name}`),
  ]) {
    await channel.purgeQueue(queue);
  }
  await fetch(`${mail}/messages`, { method: "DELETE" });
});

after(async () => {
  await broker.stop();
  await connection.close();
  await databases.close();
  sms.close();
  await admin.query(`DROP DATABASE ${database} WITH (FORCE)`);
  await admin.end();
});

const delivery = (channel: Delivery["channel"], over: Partial<Delivery> = {}): Delivery => ({
  notification_id: randomUUID(),
  tenant_id: randomUUID(),
  database,
  channel,
  not_before: null,
  to: { name: "Rina, Akter", email: "rina@acme.test", phone: "+8801700000000" },
  subject: "Approved: Two days",
  body: "Your request was approved.",
  link: "https://acme.example.test/approvals/1",
  ...over,
});

async function publish(message: object, key: string) {
  channel.publish("deliveries", key, Buffer.from(JSON.stringify(message)), {
    messageId: randomUUID(),
  });
  await channel.waitForConfirms();
}

async function until<T>(read: () => Promise<T | undefined | false>): Promise<T> {
  for (let tries = 0; tries < 80; tries++) {
    const found = await read();
    if (found) return found;
    await sleep(100);
  }
  return assert.fail("It did not happen.");
}

async function status(id: string) {
  const pool = await databases.get(database);
  const found = await pool.query(
    "SELECT status, attempts, error FROM consumer.deliveries WHERE notification_id = $1",
    [id],
  );
  return found.rows[0] as { status: string; attempts: number; error: string | null } | undefined;
}

const settled = (id: string, wanted: string) =>
  until(async () => {
    const found = await status(id);
    return found?.status === wanted && found;
  });

const mails = async () =>
  (await (await fetch(`${mail}/messages`)).json()) as {
    total: number;
    messages: { Subject: string; To: { Address: string }[] }[];
  };

const dead = () => until(async () => (await channel.checkQueue(DEAD)).messageCount === 1);

test("an email is sent once and recorded", async () => {
  const message = delivery("email");
  await publish(message, "email");
  await settled(message.notification_id, "sent");
  await publish(message, "email");
  await sleep(500);

  const inbox = await mails();
  assert.equal(inbox.total, 1);
  assert.equal(inbox.messages[0].Subject, "Approved: Two days");
  assert.deepEqual(
    inbox.messages[0].To.map((to) => to.Address),
    ["rina@acme.test"],
  );
  assert.equal((await status(message.notification_id))!.attempts, 1);
});

test("a text goes to the gateway, and a failure is retried then given up on", async () => {
  const first = delivery("sms");
  await publish(first, "sms");
  await settled(first.notification_id, "sent");
  assert.equal(texts[0].to, "+8801700000000");
  assert.ok(texts[0].message.endsWith("/approvals/1"));

  gateway = 503;
  const second = delivery("sms");
  await publish(second, "sms");
  await settled(second.notification_id, "retrying");
  gateway = 200;
  assert.ok((await settled(second.notification_id, "sent")).attempts >= 2);

  gateway = 503;
  const third = delivery("sms");
  await publish(third, "sms");
  assert.equal((await settled(third.notification_id, "failed")).attempts, 5);
  await dead();

  // Refused for good: no second try.
  gateway = 422;
  const fourth = delivery("sms");
  await publish(fourth, "sms");
  assert.equal((await settled(fourth.notification_id, "failed")).attempts, 1);
});

test("push waits for the mobile app, quiet hours are kept, and junk is dead-lettered", async () => {
  const push = delivery("push");
  await publish(push, "push");
  await settled(push.notification_id, "skipped");

  const later = delivery("email", { not_before: new Date(Date.now() + 1500).toISOString() });
  await publish(later, "email");
  await sleep(900);
  assert.equal((await mails()).total, 0);
  await settled(later.notification_id, "sent");

  await publish({ ...delivery("email"), database: "central" }, "email");
  await dead();
});

test("a company that is gone is dead-lettered, and a stop waits for the send in hand", async () => {
  await publish(delivery("email", { database: `t_${"0".repeat(32)}` }), "email");
  await dead();

  let release = () => {};
  let finished = false;
  const slow = new Broker({
    url,
    holdMs,
    handle: async () => {
      await new Promise<void>((done) => (release = done));
      finished = true;
      return { done: true };
    },
  });
  await broker.stop();
  await slow.start();
  await publish(delivery("email"), "email");
  await until(async () => (await channel.checkQueue("deliveries.email")).messageCount === 0);
  await sleep(100);

  const stopped = slow.stop();
  await sleep(200);
  release();
  await stopped;
  assert.ok(finished);
  assert.equal((await channel.checkQueue("deliveries.email")).messageCount, 0);
  await broker.start();
});

test("only a single recipient and a web link are accepted", async () => {
  const list = delivery("email", { to: { name: "Rina", email: "rina@acme.test,eve@evil.test" } });
  await publish(list, "email");
  assert.equal((await settled(list.notification_id, "failed")).attempts, 1);

  const numbers = delivery("sms", { to: { name: "Rina", phone: "+8801700000000,+8801800000000" } });
  await publish(numbers, "sms");
  await settled(numbers.notification_id, "failed");

  await channel.purgeQueue(DEAD);
  await publish(delivery("email", { link: "javascript:alert(1)" }), "email");
  await dead();
  assert.equal((await mails()).total, 0);
  assert.equal(texts.length, 0);
});

test("addresses and numbers are taken out of a provider's words", () => {
  assert.equal(
    scrub("550 <rina@acme.test> unknown, call +880 1700-000000"),
    "550 <[address]> unknown, call [number]",
  );
});
