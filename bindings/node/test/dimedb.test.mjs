import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";

import { DimeDB, uuidv7 } from "../index.mjs";

const LEDGER_TOML = `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`;

const HOLDS_TOML = `
[app]
name = "Holds"
version = 1
preset = "holds"
`;

async function withTempDir(fn) {
  const dir = mkdtempSync(join(tmpdir(), "dimedb-node-"));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("ledger preset: async & sync calls, idempotency, rejection, reads, pagination, reopen", async () => {
  await withTempDir(async (tmp) => {
    const dbDir = join(tmp, "ledger-db");
    const db = DimeDB.open(dbDir, {
      schemaToml: LEDGER_TOML,
      retryWindowMs: 600_000,
      lookupWindowMs: 3_600_000,
    });

    const id1 = uuidv7();
    const id2 = uuidv7();
    const id3 = uuidv7();
    const id4 = uuidv7();

    assert.deepEqual(
      await db.call("CreateAccount", id1, { account: 7, balance: 100 }),
      { outcome: "done", reply: { kind: "Ok" } }
    );
    assert.deepEqual(
      await db.call("CreateAccount", id2, { account: 8, balance: 0 }),
      { outcome: "done", reply: { kind: "Ok" } }
    );

    // Debit & idempotent retry
    const deb = await db.call("Debit", id3, { account: 7, amount: 30 });
    assert.deepEqual(deb, { outcome: "done", reply: { kind: "Balance", balance: 70 } });
    const retry = await db.call("Debit", id3, { account: 7, amount: 30 });
    assert.deepEqual(retry, deb);

    // Reusing an accepted ID with different arguments -> id_conflict
    assert.deepEqual(
      await db.call("Debit", id3, { account: 7, amount: 99 }),
      { outcome: "id_conflict" }
    );

    // Rejection (insufficient balance)
    assert.deepEqual(
      db.callSync("Debit", id4, { account: 7, amount: 999 }),
      { outcome: "rejected", reply: { kind: "Insufficient", balance: 70 } }
    );

    // Lock-free in-memory point read
    assert.deepEqual(db.get("accounts", 7), {
      balance: 70,
      credited: 100,
      debited: 30,
    });
    assert.equal(db.get("accounts", 999), null);

    // Paginated list in key order
    const page1 = db.list("accounts", { limit: 1 });
    assert.equal(page1.rows.length, 1);
    assert.equal(page1.rows[0].key, 7);
    assert.equal(page1.next_cursor, 7);

    const page2 = db.list("accounts", { after: page1.next_cursor, limit: 10 });
    assert.equal(page2.rows.length, 1);
    assert.equal(page2.rows[0].key, 8);
    assert.equal(page2.next_cursor, null);

    // Lookup (async & sync)
    assert.deepEqual(await db.lookup(id3), {
      state: "applied",
      reply: { kind: "Balance", balance: 70 },
    });
    assert.deepEqual(db.lookupSync(uuidv7()), {
      state: "not_applied",
      retryable: true,
    });

    // Backup
    const backupDir = join(tmp, "backup");
    const backed = db.backup(backupDir);
    assert.ok(backed.files > 0);
    assert.ok(backed.bytes > 0);

    assert.ok(db.publishedSeq() >= 3);
    assert.ok(db.stats().changes >= 3);
    assert.equal(db.isStopped(), false);

    db.close();
    db.close(); // idempotent close
    assert.equal(db.isStopped(), true);

    // Reopen from disk and verify durable state + idempotency preserved
    const reopened = DimeDB.open(dbDir, {
      schemaToml: LEDGER_TOML,
      retryWindowMs: 600_000,
      lookupWindowMs: 3_600_000,
    });
    assert.deepEqual(reopened.get("accounts", 7), {
      balance: 70,
      credited: 100,
      debited: 30,
    });
    assert.deepEqual(await reopened.call("Debit", id3, { account: 7, amount: 30 }), deb);
    reopened.close();
  });
});

test("holds preset: secondary index find and schemaPath loading", async () => {
  await withTempDir(async (tmp) => {
    const schemaPath = join(tmp, "dimedb.toml");
    writeFileSync(schemaPath, HOLDS_TOML);
    const db = DimeDB.open(join(tmp, "holds-db"), { schemaPath });

    const r1 = await db.call("Reserve", 1n, { id: 10, owner: 42, amount: 1, hold_ms: 60_000 });
    assert.equal(r1.outcome, "done");
    assert.equal(r1.reply.kind, "Held");

    const r2 = await db.call("Reserve", 2n, { id: 11, owner: 42, amount: 2, hold_ms: 60_000 });
    assert.equal(r2.outcome, "done");
    assert.equal(r2.reply.kind, "Held");

    const r3 = await db.call("Reserve", 3n, { id: 12, owner: 99, amount: 3, hold_ms: 60_000 });
    assert.equal(r3.outcome, "done");
    assert.equal(r3.reply.kind, "Held");

    const found = db.find("holds", "owner", 42);
    assert.equal(found.rows.length, 2);
    assert.deepEqual(
      found.rows.map((r) => r.key),
      [10, 11]
    );

    db.close();
  });
});

test("concurrent Promise.all group-commits accurately", async () => {
  await withTempDir(async (tmp) => {
    const db = DimeDB.open(join(tmp, "concurrent-db"), {
      schemaToml: LEDGER_TOML,
    });

    await db.call("CreateAccount", 1, { account: 1, balance: 100_000 });
    await db.call("CreateAccount", 2, { account: 2, balance: 0 });

    const N = 200;
    const results = await Promise.all(
      Array.from({ length: N }, (_, i) =>
        db.call("Transfer", 100 + i, { from: 1, to: 2, amount: 5 })
      )
    );
    for (const r of results) {
      assert.deepEqual(r, { outcome: "done", reply: { kind: "Ok" } });
    }

    assert.equal(db.get("accounts", 1).balance, 100_000 - N * 5);
    assert.equal(db.get("accounts", 2).balance, N * 5);
    // Group commit should produce far fewer batches than 202 individual writes
    assert.ok(db.stats().batches < N, `expected group commit, got ${db.stats().batches} batches`);
    db.close();
  });
});

test("custom declarative [commands.rule] and maxRows capacity limit", async () => {
  const customToml = `
[app]
name = "Wallet"
version = 1
preset = "ledger"

[[commands]]
name = "ApplyFee"
fields = [
  { name = "account", type = "u64" },
  { name = "fee", type = "u64" },
]

[commands.rule]
load = { old = { get = "accounts", key = "cmd.account", or_reject = "NoSuchAccount" } }
require = [
  { check = "cmd.fee > 0", reject = "Invalid" },
  { check = "old.balance >= cmd.fee", reject = "Insufficient", with = { balance = "old.balance" } },
]
put = [
  { table = "accounts", key = "cmd.account", set = {
    balance  = "old.balance - cmd.fee",
    credited = "old.credited",
    debited  = "old.debited + cmd.fee",
  }},
]
reply = { kind = "Balance", balance = "old.balance - cmd.fee" }
`;

  await withTempDir(async (tmp) => {
    const db = DimeDB.open(join(tmp, "custom-db"), {
      schemaToml: customToml,
      maxRows: 1,
    });

    assert.deepEqual(
      await db.call("CreateAccount", 1, { account: 1, balance: 500 }),
      { outcome: "done", reply: { kind: "Ok" } }
    );
    assert.deepEqual(
      await db.call("CreateAccount", 2, { account: 2, balance: 500 }),
      { outcome: "too_many_rows" }
    );
    assert.deepEqual(
      await db.call("ApplyFee", 3, { account: 1, fee: 25 }),
      { outcome: "done", reply: { kind: "Balance", balance: 475 } }
    );
    assert.equal(db.get("accounts", 1).balance, 475);
    db.close();
  });
});

