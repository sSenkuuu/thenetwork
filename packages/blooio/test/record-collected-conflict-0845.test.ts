// Integration: recordCollected idempotency (platform.outbound) on its own database on the local
// dev cluster (:54339). Skipped without Postgres. A replay of the same id and content is a
// no-op; the same id with other content is an IdempotencyConflictError, as in enqueue.
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { randomUUID } from "node:crypto";
import { SQL } from "../../core/src/runtime/postgres.ts";
import { SimClock } from "../../core/src/clock.ts";
import { cloneTestDb, DEV_PG_PORT } from "../../db/dev-pg.ts";
import { pgAvailable } from "../../db/test/pg.ts";
import { IdempotencyConflictError, OutboundQueue, recipientWindowHasher } from "../src/outbound-queue.ts";
import type { ChannelAdapter } from "../src/types.ts";

const user = process.env.USER ?? "postgres";
const db = `blooio_collected_${randomUUID().replaceAll("-", "")}`;
const url = `postgres://${user}@127.0.0.1:${DEV_PG_PORT}/${db}`;
const clock = new SimClock(Date.UTC(2026, 9, 9, 16));
const provider: ChannelAdapter = {
  kind: "sim",
  async send(req) {
    return { providerMessageId: `sim:${req.idempotencyKey}`, chatId: req.to, status: "sent", transport: "sim" };
  },
};

let admin: SQL, a: SQL;

describe.skipIf(!pgAvailable)("recordCollected idempotency on Postgres", () => {
  beforeAll(async () => {
    admin = new SQL({ url: `postgres://${user}@127.0.0.1:${DEV_PG_PORT}/postgres`, max: 1 });
    await cloneTestDb(db);
    a = new SQL({ url, max: 2 });
  }, 120_000);
  afterAll(async () => {
    await a?.close();
    await admin?.unsafe(`drop database if exists ${db} with (force)`).catch(() => {});
    await admin?.close();
  });

  test("the same collected id with other content conflicts; the same content replays as a no-op", async () => {
    const q = new OutboundQueue({ sql: a, clock, provider, line: "+12125550100", app: "friendship",
      checks: { live: () => true }, recipientWindowKey: recipientWindowHasher("synthetic-recipient-window") });
    const item = { id: "col-conflict-1", memberId: "m1", to: "+12125550101", kind: "reply" as const, text: "the first reply" };
    await a.begin(tx => q.recordCollected(tx, [item]));
    // Same id, same content: a replay, still one row with the original text.
    await a.begin(tx => q.recordCollected(tx, [item]));
    // Same id, other content: a conflict the caller can see, not a silent drop.
    await expect(a.begin(tx => q.recordCollected(tx, [{ ...item, text: "a different reply" }])))
      .rejects.toBeInstanceOf(IdempotencyConflictError);
    const rows = await a`select body, status from platform.outbound where id = ${item.id}`;
    expect(rows.length).toBe(1);
    expect(rows[0].body).toBe("the first reply");
    expect(rows[0].status).toBe("collected");
  });
});
