import pg from "pg";
import type { Config } from "./config.ts";

/** In order; each runs once in each company's database. Never change one that has been released. */
const MIGRATIONS = [
  `
  -- What became of each message. No address and no text: those stay with the notification service.
  CREATE TABLE consumer.deliveries (
    notification_id uuid PRIMARY KEY,
    channel varchar(8) NOT NULL CHECK (channel IN ('email','sms','push')),
    status varchar(8) NOT NULL CHECK (status IN ('sending','retrying','sent','skipped','failed')),
    attempts int NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    error varchar(500),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    sent_at timestamptz CHECK ((status = 'sent') = (sent_at IS NOT NULL))
  );
  `,
];

/** One small pool per company database. The schema is created the first time a company is seen. */
export class TenantDatabases {
  private readonly server: Config["database"];
  private readonly pools = new Map<string, Promise<pg.Pool>>();

  constructor(server: Config["database"]) {
    this.server = server;
  }

  get(database: string): Promise<pg.Pool> {
    // The name comes over the network: only a company database may be opened.
    if (!/^t_[0-9a-f]{32}$/.test(database)) {
      return Promise.reject(new Error("Not a company database name."));
    }

    let pool = this.pools.get(database);
    if (pool === undefined) {
      pool = this.open(database);
      this.pools.set(database, pool);
      // Tried again next time.
      pool.catch(() => this.pools.delete(database));
    }

    return pool;
  }

  async close(): Promise<void> {
    const pools = [...this.pools.values()];
    this.pools.clear();
    await Promise.allSettled(pools.map(async (pool) => (await pool).end()));
  }

  private async open(database: string): Promise<pg.Pool> {
    const pool = new pg.Pool({
      ...this.server,
      database,
      max: 2,
      idleTimeoutMillis: 10_000,
      connectionTimeoutMillis: 5000,
      query_timeout: 10_000,
    });
    // An idle connection the server drops must not end the process.
    pool.on("error", () => {});

    try {
      await transaction(pool, async (client) => {
        await client.query("SELECT pg_advisory_xact_lock(hashtext('consumer.migrate'))");
        await client.query("CREATE SCHEMA IF NOT EXISTS consumer");
        await client.query("CREATE TABLE IF NOT EXISTS consumer.migrations (id int PRIMARY KEY)");
        const done = await client.query<{ id: number }>("SELECT id FROM consumer.migrations");
        for (const [id, sql] of MIGRATIONS.entries()) {
          if (done.rows.some((row) => row.id === id)) continue;
          await client.query(sql);
          await client.query("INSERT INTO consumer.migrations (id) VALUES ($1)", [id]);
        }
      });
    } catch (error) {
      await pool.end();
      throw error;
    }

    return pool;
  }
}

export async function transaction<T>(
  pool: pg.Pool,
  work: (client: pg.PoolClient) => Promise<T>,
): Promise<T> {
  const client = await pool.connect();
  let broken = false;

  try {
    await client.query("BEGIN");
    const result = await work(client);
    await client.query("COMMIT");
    return result;
  } catch (error) {
    // A connection that cannot roll back is thrown away, not handed to the next caller.
    await client.query("ROLLBACK").catch(() => (broken = true));
    throw error;
  } finally {
    client.release(broken);
  }
}
