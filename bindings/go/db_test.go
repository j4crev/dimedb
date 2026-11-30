package dimedb_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	dimedb "github.com/j4crev/dimedb/bindings/go"
)

const ledgerTOML = `
[app]
name = "Ledger"
version = 1
preset = "ledger"
`

const holdsTOML = `
[app]
name = "Holds"
version = 1
preset = "holds"
`

type Account struct {
	Balance  uint64 `json:"balance"`
	Credited uint64 `json:"credited"`
	Debited  uint64 `json:"debited"`
}

type BalanceReply struct {
	Kind    string `json:"kind"`
	Balance uint64 `json:"balance"`
}

func TestLedgerCRUDIdempotencyBackupAndReopen(t *testing.T) {
	tmp := t.TempDir()
	dbDir := filepath.Join(tmp, "ledger-db")
	ctx := context.Background()

	db, err := dimedb.Open(dbDir, dimedb.Options{
		SchemaToml:     ledgerTOML,
		RetryWindowMs:  dimedb.Uint64(600_000),
		LookupWindowMs: dimedb.Uint64(3_600_000),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	id1 := dimedb.UUIDv7()
	id2 := dimedb.UUIDv7()
	id3 := dimedb.UUIDv7()
	id4 := dimedb.UUIDv7()

	out, err := db.Call(ctx, "CreateAccount", id1, map[string]any{"account": 7, "balance": 100})
	if err != nil || out.Outcome != "done" {
		t.Fatalf("CreateAccount 7: out=%+v err=%v", out, err)
	}
	out, err = db.Call(ctx, "CreateAccount", id2, map[string]any{"account": 8, "balance": 0})
	if err != nil || out.Outcome != "done" {
		t.Fatalf("CreateAccount 8: out=%+v err=%v", out, err)
	}

	// Debit + idempotent retry
	deb, err := db.Call(ctx, "Debit", id3, map[string]any{"account": 7, "amount": 30})
	if err != nil || deb.Outcome != "done" {
		t.Fatalf("Debit: out=%+v err=%v", deb, err)
	}
	var rep BalanceReply
	if err := deb.DecodeReply(&rep); err != nil || rep.Kind != "Balance" || rep.Balance != 70 {
		t.Fatalf("unexpected reply: %+v err=%v", rep, err)
	}
	retry, err := db.Call(ctx, "Debit", id3, map[string]any{"account": 7, "amount": 30})
	if err != nil || retry.Outcome != "done" || string(retry.Reply) != string(deb.Reply) {
		t.Fatalf("retry mismatch: %+v err=%v", retry, err)
	}

	// Conflicting reuse of an accepted ID
	conflict, err := db.Call(ctx, "Debit", id3, map[string]any{"account": 7, "amount": 99})
	if err != nil || conflict.Outcome != "id_conflict" {
		t.Fatalf("expected id_conflict, got %+v err=%v", conflict, err)
	}

	// Sync call rejection
	rej, err := db.CallSync("Debit", id4, map[string]any{"account": 7, "amount": 999})
	if err != nil || rej.Outcome != "rejected" {
		t.Fatalf("expected rejected, got %+v err=%v", rej, err)
	}

	// Point read
	var acct Account
	found, err := db.Get("accounts", 7, &acct)
	if err != nil || !found || acct.Balance != 70 || acct.Credited != 100 || acct.Debited != 30 {
		t.Fatalf("Get(7): found=%v acct=%+v err=%v", found, acct, err)
	}
	found, err = db.Get("accounts", 999, &acct)
	if err != nil || found {
		t.Fatalf("Get(999): found=%v err=%v", found, err)
	}

	// Paginated List
	p1, err := db.List("accounts", dimedb.ListOptions{Limit: 1})
	if err != nil || len(p1.Rows) != 1 || string(p1.Rows[0].Key) != "7" {
		t.Fatalf("List page 1: %+v err=%v", p1, err)
	}
	var cursor uint64
	if err := json.Unmarshal(p1.NextCursor, &cursor); err != nil || cursor != 7 {
		t.Fatalf("unexpected next cursor: %s err=%v", string(p1.NextCursor), err)
	}
	p2, err := db.List("accounts", dimedb.ListOptions{After: cursor, Limit: 10})
	if err != nil || len(p2.Rows) != 1 || string(p2.Rows[0].Key) != "8" {
		t.Fatalf("List page 2: %+v err=%v", p2, err)
	}

	// Lookup
	lk, err := db.Lookup(id3)
	if err != nil || lk.State != "applied" {
		t.Fatalf("Lookup(id3): %+v err=%v", lk, err)
	}
	lkMissing, err := db.Lookup(dimedb.UUIDv7())
	if err != nil || lkMissing.State != "not_applied" || lkMissing.Retryable == nil || !*lkMissing.Retryable {
		t.Fatalf("Lookup(missing): %+v err=%v", lkMissing, err)
	}

	// Backup + stats
	backed, err := db.Backup(filepath.Join(tmp, "backup"))
	if err != nil || backed.Files == 0 || backed.Bytes == 0 {
		t.Fatalf("Backup: %+v err=%v", backed, err)
	}
	if db.PublishedSeq() < 3 {
		t.Fatalf("expected published seq >= 3, got %d", db.PublishedSeq())
	}
	if db.IsStopped() {
		t.Fatalf("expected db not stopped")
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := db.Close(); err != nil { // idempotent
		t.Fatalf("second Close: %v", err)
	}
	if !db.IsStopped() {
		t.Fatalf("expected stopped after Close")
	}

	// Reopen and verify durability + idempotency
	reopened, err := dimedb.Open(dbDir, dimedb.Options{
		SchemaToml:     ledgerTOML,
		RetryWindowMs:  dimedb.Uint64(600_000),
		LookupWindowMs: dimedb.Uint64(3_600_000),
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	var acct2 Account
	found, err = reopened.Get("accounts", 7, &acct2)
	if err != nil || !found || acct2.Balance != 70 {
		t.Fatalf("reopened Get(7): found=%v acct=%+v err=%v", found, acct2, err)
	}
	retry2, err := reopened.Call(ctx, "Debit", id3, map[string]any{"account": 7, "amount": 30})
	if err != nil || retry2.Outcome != "done" || string(retry2.Reply) != string(deb.Reply) {
		t.Fatalf("reopened retry: %+v err=%v", retry2, err)
	}
}

func TestHoldsSecondaryIndexAndSchemaPath(t *testing.T) {
	tmp := t.TempDir()
	schemaPath := filepath.Join(tmp, "dimedb.toml")
	if err := os.WriteFile(schemaPath, []byte(holdsTOML), 0o600); err != nil {
		t.Fatal(err)
	}

	db, err := dimedb.Open(filepath.Join(tmp, "holds-db"), dimedb.Options{
		SchemaPath: schemaPath,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	for i, h := range []map[string]any{
		{"id": 10, "owner": 42, "amount": 1, "hold_ms": 60_000},
		{"id": 11, "owner": 42, "amount": 2, "hold_ms": 60_000},
		{"id": 12, "owner": 99, "amount": 3, "hold_ms": 60_000},
	} {
		out, err := db.Call(ctx, "Reserve", i+1, h)
		if err != nil || out.Outcome != "done" {
			t.Fatalf("Reserve %d: out=%+v err=%v", i, out, err)
		}
	}

	found, err := db.Find("holds", "owner", 42, 0)
	if err != nil || len(found.Rows) != 2 {
		t.Fatalf("Find(owner=42): %+v err=%v", found, err)
	}
	if string(found.Rows[0].Key) != "10" || string(found.Rows[1].Key) != "11" {
		t.Fatalf("unexpected keys: %s, %s", found.Rows[0].Key, found.Rows[1].Key)
	}
}

func TestConcurrentGoroutinesGroupCommit(t *testing.T) {
	db, err := dimedb.Open(filepath.Join(t.TempDir(), "conc-db"), dimedb.Options{
		SchemaToml: ledgerTOML,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	if _, err := db.Call(ctx, "CreateAccount", 1, map[string]any{"account": 1, "balance": 100_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Call(ctx, "CreateAccount", 2, map[string]any{"account": 2, "balance": 0}); err != nil {
		t.Fatal(err)
	}

	const N = 300
	var wg sync.WaitGroup
	errs := make(chan error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out, err := db.Call(ctx, "Transfer", 100+i, map[string]any{"from": 1, "to": 2, "amount": 5})
			if err != nil {
				errs <- err
				return
			}
			if out.Outcome != "done" {
				errs <- os.ErrInvalid
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Transfer failed: %v", err)
	}

	var a1, a2 Account
	if _, err := db.Get("accounts", 1, &a1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get("accounts", 2, &a2); err != nil {
		t.Fatal(err)
	}
	if a1.Balance != 100_000-N*5 || a2.Balance != N*5 {
		t.Fatalf("unexpected balances: a1=%+v a2=%+v", a1, a2)
	}
	stats, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.Batches >= N {
		t.Fatalf("expected group commit (< %d batches), got %d", N, stats.Batches)
	}
}

func TestCustomRuleMaxRowsAndContextCancel(t *testing.T) {
	const customTOML = `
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
`
	db, err := dimedb.Open(filepath.Join(t.TempDir(), "custom-db"), dimedb.Options{
		SchemaToml: customTOML,
		MaxRows:    dimedb.Uint64(1),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	ctx := context.Background()
	out, err := db.Call(ctx, "CreateAccount", 1, map[string]any{"account": 1, "balance": 500})
	if err != nil || out.Outcome != "done" {
		t.Fatalf("CreateAccount 1: %+v err=%v", out, err)
	}
	out, err = db.Call(ctx, "CreateAccount", 2, map[string]any{"account": 2, "balance": 500})
	if err != nil || out.Outcome != "too_many_rows" {
		t.Fatalf("expected too_many_rows, got %+v err=%v", out, err)
	}
	out, err = db.Call(ctx, "ApplyFee", 3, map[string]any{"account": 1, "fee": 25})
	if err != nil || out.Outcome != "done" {
		t.Fatalf("ApplyFee: %+v err=%v", out, err)
	}
	var acct Account
	if _, err := db.Get("accounts", 1, &acct); err != nil || acct.Balance != 475 {
		t.Fatalf("expected balance 475, got %+v err=%v", acct, err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.Call(canceled, "ApplyFee", 4, map[string]any{"account": 1, "fee": 1}); err == nil {
		t.Fatalf("expected context canceled error")
	}
}

