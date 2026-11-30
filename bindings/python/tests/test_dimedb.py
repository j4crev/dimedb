import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from dimedb import DimeDB, uuidv7

LEDGER_TOML = """
[app]
name = "Ledger"
version = 1
preset = "ledger"
"""

HOLDS_TOML = """
[app]
name = "Holds"
version = 1
preset = "holds"
"""


def test_ledger_sync_crud_idempotency_backup_and_reopen(tmp_path: Path) -> None:
    db_dir = tmp_path / "ledger-db"
    id1 = uuidv7()
    id2 = uuidv7()
    id3 = uuidv7()
    id4 = uuidv7()

    with DimeDB.open(
        db_dir,
        schema_toml=LEDGER_TOML,
        retry_window_ms=600_000,
        lookup_window_ms=3_600_000,
    ) as db:
        assert db.call("CreateAccount", id1, {"account": 7, "balance": 100}) == {
            "outcome": "done",
            "reply": {"kind": "Ok"},
        }
        assert db.call("CreateAccount", id2, {"account": 8, "balance": 0}) == {
            "outcome": "done",
            "reply": {"kind": "Ok"},
        }

        deb = db.call("Debit", id3, {"account": 7, "amount": 30})
        assert deb == {"outcome": "done", "reply": {"kind": "Balance", "balance": 70}}
        # Idempotent retry
        assert db.call("Debit", id3, {"account": 7, "amount": 30}) == deb
        # Conflicting reuse of an accepted request ID
        assert db.call("Debit", id3, {"account": 7, "amount": 99}) == {
            "outcome": "id_conflict"
        }
        # Rejection
        assert db.call("Debit", id4, {"account": 7, "amount": 999}) == {
            "outcome": "rejected",
            "reply": {"kind": "Insufficient", "balance": 70},
        }

        # Point reads & pagination
        assert db.get("accounts", 7) == {"balance": 70, "credited": 100, "debited": 30}
        assert db.get("accounts", 999) is None

        p1 = db.list("accounts", limit=1)
        assert len(p1["rows"]) == 1
        assert p1["rows"][0]["key"] == 7
        assert p1["next_cursor"] == 7

        p2 = db.list("accounts", after=p1["next_cursor"], limit=10)
        assert len(p2["rows"]) == 1
        assert p2["rows"][0]["key"] == 8
        assert p2["next_cursor"] is None

        # Lookup
        assert db.lookup(id3) == {
            "state": "applied",
            "reply": {"kind": "Balance", "balance": 70},
        }
        assert db.lookup(uuidv7()) == {"state": "not_applied", "retryable": True}

        # Backup
        copied = db.backup(tmp_path / "backup")
        assert copied["files"] > 0
        assert copied["bytes"] > 0
        assert db.published_seq() >= 3
        assert db.stats()["changes"] >= 3
        assert db.is_stopped() is False

    # Reopen and verify durability + idempotency across restart
    with DimeDB.open(
        db_dir,
        schema_toml=LEDGER_TOML,
        retry_window_ms=600_000,
        lookup_window_ms=3_600_000,
    ) as reopened:
        assert reopened.get("accounts", 7) == {
            "balance": 70,
            "credited": 100,
            "debited": 30,
        }
        assert reopened.call("Debit", id3, {"account": 7, "amount": 30}) == deb


def test_holds_preset_secondary_index_and_schema_path(tmp_path: Path) -> None:
    schema_file = tmp_path / "dimedb.toml"
    schema_file.write_text(HOLDS_TOML)

    with DimeDB.open(tmp_path / "holds-db", schema_path=schema_file) as db:
        r1 = db.call("Reserve", 1, {"id": 10, "owner": 42, "amount": 1, "hold_ms": 60_000})
        assert r1["outcome"] == "done" and r1["reply"]["kind"] == "Held"
        r2 = db.call("Reserve", 2, {"id": 11, "owner": 42, "amount": 2, "hold_ms": 60_000})
        assert r2["outcome"] == "done" and r2["reply"]["kind"] == "Held"
        r3 = db.call("Reserve", 3, {"id": 12, "owner": 99, "amount": 3, "hold_ms": 60_000})
        assert r3["outcome"] == "done" and r3["reply"]["kind"] == "Held"

        found = db.find("holds", "owner", 42)
        assert [row["key"] for row in found["rows"]] == [10, 11]


def test_asyncio_concurrent_group_commit(tmp_path: Path) -> None:
    async def run() -> None:
        async with DimeDB.open(tmp_path / "async-db", schema_toml=LEDGER_TOML) as db:
            await db.call_async("CreateAccount", 1, {"account": 1, "balance": 100_000})
            await db.call_async("CreateAccount", 2, {"account": 2, "balance": 0})

            n = 200
            results = await asyncio.gather(
                *[
                    db.call_async("Transfer", 100 + i, {"from": 1, "to": 2, "amount": 5})
                    for i in range(n)
                ]
            )
            for res in results:
                assert res == {"outcome": "done", "reply": {"kind": "Ok"}}

            assert db.get("accounts", 1)["balance"] == 100_000 - n * 5
            assert db.get("accounts", 2)["balance"] == n * 5
            assert db.stats()["batches"] < n

            lk = await db.lookup_async(100)
            assert lk == {"state": "applied", "reply": {"kind": "Ok"}}

    asyncio.run(run())


def test_threaded_gil_release_group_commit(tmp_path: Path) -> None:
    with DimeDB.open(tmp_path / "thread-db", schema_toml=LEDGER_TOML) as db:
        db.call("CreateAccount", 1, {"account": 1, "balance": 50_000})
        db.call("CreateAccount", 2, {"account": 2, "balance": 0})

        def worker(i: int) -> dict:
            return db.call("Transfer", 1000 + i, {"from": 1, "to": 2, "amount": 2})

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(worker, range(100)))

        assert all(r == {"outcome": "done", "reply": {"kind": "Ok"}} for r in results)
        assert db.get("accounts", 1)["balance"] == 50_000 - 200
        assert db.get("accounts", 2)["balance"] == 200


def test_custom_declarative_rule_and_max_rows(tmp_path: Path) -> None:
    custom_toml = """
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
"""
    with DimeDB.open(tmp_path / "custom-db", schema_toml=custom_toml, max_rows=1) as db:
        assert db.call("CreateAccount", 1, {"account": 1, "balance": 500}) == {
            "outcome": "done",
            "reply": {"kind": "Ok"},
        }
        assert db.call("CreateAccount", 2, {"account": 2, "balance": 500}) == {
            "outcome": "too_many_rows"
        }
        assert db.call("ApplyFee", 3, {"account": 1, "fee": 25}) == {
            "outcome": "done",
            "reply": {"kind": "Balance", "balance": 475},
        }
        assert db.get("accounts", 1)["balance"] == 475

