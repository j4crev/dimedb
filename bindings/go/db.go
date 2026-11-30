// Package dimedb provides zero-cgo (CGO_ENABLED=0) in-process Go bindings for
// dimeDB via purego and libdimedb (bindings/ffi).
//
// Reads (Get, List, Find) execute lock-free against dimeDB's in-memory
// Copy-on-Write B-tree. Concurrent Call(ctx, ...) goroutines submit
// non-blockingly via Engine::submit and park on normal Go channels while a
// single background poller drains completed group-commit batches—preventing OS
// thread explosion under high goroutine concurrency.
package dimedb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
)

// ErrClosed is returned when operating on a closed DB.
var ErrClosed = errors.New("dimedb: database is closed")

// Options configures opening an in-process dimeDB database.
type Options struct {
	// LibraryPath overrides dynamic library discovery for libdimedb.so/.dylib.
	// If empty, DIMEDB_LIB_PATH, executable dir, repo target dir, and system
	// library paths are searched automatically.
	LibraryPath string

	// SchemaPath points to a dimedb.toml file (auto-loads sibling dimedb.lock if present).
	SchemaPath string
	// SchemaToml supplies inline dimedb.toml text (alternative to SchemaPath).
	SchemaToml string
	// LockToml optionally supplies inline dimedb.lock text when using SchemaToml.
	LockToml string

	// WasmPath optionally points to a compiled .wasm rules module.
	WasmPath string
	// WasmBytes optionally supplies raw .wasm rules bytes.
	WasmBytes []byte

	LogSize              uint64
	RetryWindowMs        *uint64
	LookupWindowMs       *uint64
	KeySkewMs            *uint64
	DiskLimit            *uint64
	MaxRows              *uint64
	MaxRequestIDs        *uint64
	MaxBatchOps          *uint64
	MaxWaiters           *uint64
	MaxConcurrentLookups *uint64

	FuelPerCheck          *uint64
	MaxMemoryBytes        *uint64
	MaxWritesPerCheck     *uint64
	MaxWriteBytesPerCheck *uint64
}

// Uint64 is a convenience helper for optional *uint64 fields in Options.
func Uint64(v uint64) *uint64 { return &v }

type openConfigJSON struct {
	Dir                   string  `json:"dir"`
	SchemaPath            string  `json:"schema_path,omitempty"`
	SchemaToml            string  `json:"schema_toml,omitempty"`
	LockToml              string  `json:"lock_toml,omitempty"`
	WasmPath              string  `json:"wasm_path,omitempty"`
	LogSize               *uint64 `json:"log_size,omitempty"`
	RetryWindowMs         *uint64 `json:"retry_window_ms,omitempty"`
	LookupWindowMs        *uint64 `json:"lookup_window_ms,omitempty"`
	KeySkewMs             *uint64 `json:"key_skew_ms,omitempty"`
	DiskLimit             *uint64 `json:"disk_limit,omitempty"`
	MaxRows               *uint64 `json:"max_rows,omitempty"`
	MaxRequestIDs         *uint64 `json:"max_request_ids,omitempty"`
	MaxBatchOps           *uint64 `json:"max_batch_ops,omitempty"`
	MaxWaiters            *uint64 `json:"max_waiters,omitempty"`
	MaxConcurrentLookups  *uint64 `json:"max_concurrent_lookups,omitempty"`
	FuelPerCheck          *uint64 `json:"fuel_per_check,omitempty"`
	MaxMemoryBytes        *uint64 `json:"max_memory_bytes,omitempty"`
	MaxWritesPerCheck     *uint64 `json:"max_writes_per_check,omitempty"`
	MaxWriteBytesPerCheck *uint64 `json:"max_write_bytes_per_check,omitempty"`
}

// Outcome is the result of a dimeDB command execution.
type Outcome struct {
	Outcome string          `json:"outcome"`
	Reply   json.RawMessage `json:"reply,omitempty"`
}

// DecodeReply unmarshals the command's reply payload into dst.
func (o *Outcome) DecodeReply(dst any) error {
	if len(o.Reply) == 0 {
		return errors.New("dimedb: outcome has no reply payload")
	}
	return json.Unmarshal(o.Reply, dst)
}

// LookupResult reports what became of a request ID.
type LookupResult struct {
	State     string          `json:"state"`
	Reply     json.RawMessage `json:"reply,omitempty"`
	Retryable *bool           `json:"retryable,omitempty"`
}

// RowEntry holds one table row returned by List or Find.
type RowEntry struct {
	Key json.RawMessage `json:"key"`
	Row json.RawMessage `json:"row"`
}

// ListOptions configures paginated table scans.
type ListOptions struct {
	After any
	Limit uint32
}

// ListResult holds one page of rows and the next cursor (nil if complete).
type ListResult struct {
	Rows       []RowEntry      `json:"rows"`
	NextCursor json.RawMessage `json:"next_cursor"`
}

// FindResult holds rows matching a secondary-index query.
type FindResult struct {
	Rows []RowEntry `json:"rows"`
}

// Stats holds engine commit counters.
type Stats struct {
	Batches uint64 `json:"batches"`
	Changes uint64 `json:"changes"`
}

// BackupResult reports the files and bytes written by Backup.
type BackupResult struct {
	Files uint64 `json:"files"`
	Bytes uint64 `json:"bytes"`
}

// SwapResult reports Wasm hot-swap compilation and instantiation timings.
type SwapResult struct {
	CompileUs     uint64 `json:"compile_us"`
	InstantiateUs uint64 `json:"instantiate_us"`
}

type completionMsg struct {
	raw []byte
	err error
}

// DB is an in-process dimeDB engine handle safe for concurrent use by many goroutines.
type DB struct {
	ffi        *ffiFuncs
	mu         sync.RWMutex
	handle     uintptr
	nextTag    atomic.Uint64
	pendingMu  sync.Mutex
	pending    map[uint64]chan completionMsg
	pollerDone chan struct{}
	closeOnce  sync.Once
}

// Open opens or creates a dimeDB database in dir.
func Open(dir string, opts Options) (*DB, error) {
	ffi, err := loadFFI(opts.LibraryPath)
	if err != nil {
		return nil, err
	}

	cfg := openConfigJSON{
		Dir:                   dir,
		SchemaPath:            opts.SchemaPath,
		SchemaToml:            opts.SchemaToml,
		LockToml:              opts.LockToml,
		WasmPath:              opts.WasmPath,
		RetryWindowMs:         opts.RetryWindowMs,
		LookupWindowMs:        opts.LookupWindowMs,
		KeySkewMs:             opts.KeySkewMs,
		DiskLimit:             opts.DiskLimit,
		MaxRows:               opts.MaxRows,
		MaxRequestIDs:         opts.MaxRequestIDs,
		MaxBatchOps:           opts.MaxBatchOps,
		MaxWaiters:            opts.MaxWaiters,
		MaxConcurrentLookups:  opts.MaxConcurrentLookups,
		FuelPerCheck:          opts.FuelPerCheck,
		MaxMemoryBytes:        opts.MaxMemoryBytes,
		MaxWritesPerCheck:     opts.MaxWritesPerCheck,
		MaxWriteBytesPerCheck: opts.MaxWriteBytesPerCheck,
	}
	if opts.LogSize > 0 {
		v := opts.LogSize
		cfg.LogSize = &v
	}

	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("dimedb: marshal open config: %w", err)
	}

	cfgPtr, cfgLen := bytesPtrLen(cfgBytes)
	wasmPtr, wasmLen := bytesPtrLen(opts.WasmBytes)
	var errPtr *byte
	var errLen uintptr

	handle := ffi.open(cfgPtr, cfgLen, wasmPtr, wasmLen, &errPtr, &errLen)
	runtime.KeepAlive(cfgBytes)
	runtime.KeepAlive(opts.WasmBytes)

	if handle == 0 {
		msg := string(takeBuf(ffi, errPtr, errLen))
		if msg == "" {
			msg = "unknown error opening database"
		}
		return nil, fmt.Errorf("dimedb: %s", msg)
	}

	db := &DB{
		ffi:        ffi,
		handle:     handle,
		pending:    make(map[uint64]chan completionMsg),
		pollerDone: make(chan struct{}),
	}
	go db.pollLoop(handle)
	return db, nil
}

func (db *DB) pollLoop(handle uintptr) {
	defer close(db.pollerDone)
	for {
		var outPtr *byte
		var outLen uintptr
		rc := db.ffi.pollCompletions(handle, 50, &outPtr, &outLen)
		if rc == 0 {
			continue
		}
		if rc < 0 {
			db.failAllPending(ErrClosed)
			return
		}
		buf := takeBuf(db.ffi, outPtr, outLen)
		if len(buf) < 4 {
			continue
		}
		count := binary.LittleEndian.Uint32(buf[0:4])
		offset := 4
		for i := uint32(0); i < count && offset+12 <= len(buf); i++ {
			tag := binary.LittleEndian.Uint64(buf[offset : offset+8])
			jlen := int(binary.LittleEndian.Uint32(buf[offset+8 : offset+12]))
			offset += 12
			if offset+jlen > len(buf) {
				break
			}
			payload := make([]byte, jlen)
			copy(payload, buf[offset:offset+jlen])
			offset += jlen

			db.pendingMu.Lock()
			ch, ok := db.pending[tag]
			if ok {
				delete(db.pending, tag)
			}
			db.pendingMu.Unlock()
			if ok {
				ch <- completionMsg{raw: payload}
			}
		}
	}
}

func (db *DB) failAllPending(err error) {
	db.pendingMu.Lock()
	defer db.pendingMu.Unlock()
	for tag, ch := range db.pending {
		delete(db.pending, tag)
		ch <- completionMsg{err: err}
	}
}

func formatRequestID(id any) ([]byte, error) {
	switch v := id.(type) {
	case string:
		return []byte(v), nil
	case int:
		if v < 0 {
			return nil, errors.New("dimedb: request ID must be non-negative")
		}
		return []byte(strconv.FormatInt(int64(v), 10)), nil
	case int64:
		if v < 0 {
			return nil, errors.New("dimedb: request ID must be non-negative")
		}
		return []byte(strconv.FormatInt(v, 10)), nil
	case uint64:
		return []byte(strconv.FormatUint(v, 10)), nil
	case uint:
		return []byte(strconv.FormatUint(uint64(v), 10)), nil
	case fmt.Stringer:
		return []byte(v.String()), nil
	default:
		return nil, fmt.Errorf("dimedb: unsupported request ID type %T", id)
	}
}

func marshalArgs(args any) ([]byte, error) {
	if args == nil {
		return []byte("{}"), nil
	}
	if raw, ok := args.(json.RawMessage); ok {
		return raw, nil
	}
	return json.Marshal(args)
}

// Call executes a command concurrently without blocking OS threads: it submits
// non-blockingly into dimeDB's group-commit batch and waits on a Go channel
// until durable or ctx is cancelled.
func (db *DB) Call(ctx context.Context, command string, requestID any, args any) (*Outcome, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reqBytes, err := formatRequestID(requestID)
	if err != nil {
		return nil, err
	}
	argsBytes, err := marshalArgs(args)
	if err != nil {
		return nil, fmt.Errorf("dimedb: marshal args: %w", err)
	}
	cmdBytes := []byte(command)

	tag := db.nextTag.Add(1)
	ch := make(chan completionMsg, 1)
	db.pendingMu.Lock()
	db.pending[tag] = ch
	db.pendingMu.Unlock()

	db.mu.RLock()
	if db.handle == 0 {
		db.mu.RUnlock()
		db.pendingMu.Lock()
		delete(db.pending, tag)
		db.pendingMu.Unlock()
		return nil, ErrClosed
	}

	cmdPtr, cmdLen := bytesPtrLen(cmdBytes)
	reqPtr, reqLen := bytesPtrLen(reqBytes)
	argsPtr, argsLen := bytesPtrLen(argsBytes)
	var errPtr *byte
	var errLen uintptr

	rc := db.ffi.submit(db.handle, cmdPtr, cmdLen, reqPtr, reqLen, argsPtr, argsLen, tag, &errPtr, &errLen)
	runtime.KeepAlive(cmdBytes)
	runtime.KeepAlive(reqBytes)
	runtime.KeepAlive(argsBytes)
	db.mu.RUnlock()

	if rc != 0 {
		db.pendingMu.Lock()
		delete(db.pending, tag)
		db.pendingMu.Unlock()
		msg := string(takeBuf(db.ffi, errPtr, errLen))
		if msg == "" {
			msg = fmt.Sprintf("submit failed (code %d)", rc)
		}
		return nil, fmt.Errorf("dimedb: %s", msg)
	}

	select {
	case msg := <-ch:
		if msg.err != nil {
			return nil, msg.err
		}
		var out Outcome
		if err := json.Unmarshal(msg.raw, &out); err != nil {
			return nil, fmt.Errorf("dimedb: decode outcome: %w", err)
		}
		return &out, nil
	case <-ctx.Done():
		db.pendingMu.Lock()
		delete(db.pending, tag)
		db.pendingMu.Unlock()
		return nil, ctx.Err()
	}
}

// CallSync executes a command synchronously on the calling OS thread.
func (db *DB) CallSync(command string, requestID any, args any) (*Outcome, error) {
	reqBytes, err := formatRequestID(requestID)
	if err != nil {
		return nil, err
	}
	argsBytes, err := marshalArgs(args)
	if err != nil {
		return nil, fmt.Errorf("dimedb: marshal args: %w", err)
	}
	cmdBytes := []byte(command)

	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}

	cmdPtr, cmdLen := bytesPtrLen(cmdBytes)
	reqPtr, reqLen := bytesPtrLen(reqBytes)
	argsPtr, argsLen := bytesPtrLen(argsBytes)
	var outPtr *byte
	var outLen uintptr

	rc := db.ffi.callSync(db.handle, cmdPtr, cmdLen, reqPtr, reqLen, argsPtr, argsLen, &outPtr, &outLen)
	runtime.KeepAlive(cmdBytes)
	runtime.KeepAlive(reqBytes)
	runtime.KeepAlive(argsBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var out Outcome
	if err := json.Unmarshal(buf, &out); err != nil {
		return nil, fmt.Errorf("dimedb: decode outcome: %w", err)
	}
	return &out, nil
}

// Lookup checks what became of requestID (applied, not_applied, or unknown).
func (db *DB) Lookup(requestID any) (*LookupResult, error) {
	reqBytes, err := formatRequestID(requestID)
	if err != nil {
		return nil, err
	}

	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}

	reqPtr, reqLen := bytesPtrLen(reqBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.lookup(db.handle, reqPtr, reqLen, &outPtr, &outLen)
	runtime.KeepAlive(reqBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var res LookupResult
	if err := json.Unmarshal(buf, &res); err != nil {
		return nil, fmt.Errorf("dimedb: decode lookup: %w", err)
	}
	return &res, nil
}

// GetRaw performs a lock-free in-memory point lookup by primary key, returning
// raw JSON bytes and whether the row existed.
func (db *DB) GetRaw(table string, key any) (json.RawMessage, bool, error) {
	keyBytes, err := json.Marshal(key)
	if err != nil {
		return nil, false, fmt.Errorf("dimedb: marshal key: %w", err)
	}
	tblBytes := []byte(table)

	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, false, ErrClosed
	}

	tblPtr, tblLen := bytesPtrLen(tblBytes)
	keyPtr, keyLen := bytesPtrLen(keyBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.get(db.handle, tblPtr, tblLen, keyPtr, keyLen, &outPtr, &outLen)
	runtime.KeepAlive(tblBytes)
	runtime.KeepAlive(keyBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, false, fmt.Errorf("dimedb: %s", string(buf))
	}
	if len(buf) == 0 || string(buf) == "null" {
		return nil, false, nil
	}
	return json.RawMessage(buf), true, nil
}

// Get performs a lock-free in-memory point lookup by primary key and unmarshals
// the row into dst (if non-nil). Returns (found, err).
func (db *DB) Get(table string, key any, dst any) (bool, error) {
	raw, found, err := db.GetRaw(table, key)
	if err != nil || !found {
		return found, err
	}
	if dst != nil {
		if err := json.Unmarshal(raw, dst); err != nil {
			return true, fmt.Errorf("dimedb: decode row: %w", err)
		}
	}
	return true, nil
}

// List performs a lock-free paginated scan over table in logical key order.
func (db *DB) List(table string, opts ListOptions) (*ListResult, error) {
	var afterBytes []byte
	if opts.After != nil {
		var err error
		afterBytes, err = json.Marshal(opts.After)
		if err != nil {
			return nil, fmt.Errorf("dimedb: marshal after cursor: %w", err)
		}
	}
	tblBytes := []byte(table)

	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}

	tblPtr, tblLen := bytesPtrLen(tblBytes)
	afterPtr, afterLen := bytesPtrLen(afterBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.list(db.handle, tblPtr, tblLen, afterPtr, afterLen, opts.Limit, &outPtr, &outLen)
	runtime.KeepAlive(tblBytes)
	runtime.KeepAlive(afterBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var res ListResult
	if err := json.Unmarshal(buf, &res); err != nil {
		return nil, fmt.Errorf("dimedb: decode list: %w", err)
	}
	return &res, nil
}

// Find performs a lock-free secondary-index lookup on table.field == value.
func (db *DB) Find(table string, field string, value any, limit uint32) (*FindResult, error) {
	valBytes, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("dimedb: marshal index value: %w", err)
	}
	tblBytes := []byte(table)
	fieldBytes := []byte(field)

	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}

	tblPtr, tblLen := bytesPtrLen(tblBytes)
	fieldPtr, fieldLen := bytesPtrLen(fieldBytes)
	valPtr, valLen := bytesPtrLen(valBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.find(db.handle, tblPtr, tblLen, fieldPtr, fieldLen, valPtr, valLen, limit, &outPtr, &outLen)
	runtime.KeepAlive(tblBytes)
	runtime.KeepAlive(fieldBytes)
	runtime.KeepAlive(valBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var res FindResult
	if err := json.Unmarshal(buf, &res); err != nil {
		return nil, fmt.Errorf("dimedb: decode find: %w", err)
	}
	return &res, nil
}

// HotSwap replaces the WebAssembly rules module without restarting.
func (db *DB) HotSwap(wasmBytes []byte) (*SwapResult, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}
	wPtr, wLen := bytesPtrLen(wasmBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.hotSwap(db.handle, wPtr, wLen, &outPtr, &outLen)
	runtime.KeepAlive(wasmBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var res SwapResult
	if err := json.Unmarshal(buf, &res); err != nil {
		return nil, fmt.Errorf("dimedb: decode swap result: %w", err)
	}
	return &res, nil
}

// Backup creates a consistent backup copy of the running database in targetDir.
func (db *DB) Backup(targetDir string) (*BackupResult, error) {
	dirBytes := []byte(targetDir)
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}
	dirPtr, dirLen := bytesPtrLen(dirBytes)
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.backup(db.handle, dirPtr, dirLen, &outPtr, &outLen)
	runtime.KeepAlive(dirBytes)

	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var res BackupResult
	if err := json.Unmarshal(buf, &res); err != nil {
		return nil, fmt.Errorf("dimedb: decode backup result: %w", err)
	}
	return &res, nil
}

// PublishedSeq returns the last sequence number committed and visible to readers.
func (db *DB) PublishedSeq() uint64 {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return 0
	}
	return db.ffi.publishedSeq(db.handle)
}

// Stats returns engine batch and change counters.
func (db *DB) Stats() (*Stats, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return nil, ErrClosed
	}
	var outPtr *byte
	var outLen uintptr
	rc := db.ffi.stats(db.handle, &outPtr, &outLen)
	buf := takeBuf(db.ffi, outPtr, outLen)
	if rc != 0 {
		return nil, fmt.Errorf("dimedb: %s", string(buf))
	}
	var s Stats
	if err := json.Unmarshal(buf, &s); err != nil {
		return nil, fmt.Errorf("dimedb: decode stats: %w", err)
	}
	return &s, nil
}

// IsStopped returns true if the database is closed or stopped after a disk error.
func (db *DB) IsStopped() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.handle == 0 {
		return true
	}
	return db.ffi.isStopped(db.handle) != 0
}

// Close cleanly shuts down the database, writing a whole-state snapshot.
// Calling Close more than once is a no-op.
func (db *DB) Close() error {
	var closeErr error
	db.closeOnce.Do(func() {
		// Phase 1: wake the completion poller immediately without freeing handle.
		db.mu.RLock()
		h := db.handle
		if h != 0 {
			db.ffi.beginClose(h)
		}
		db.mu.RUnlock()

		// Wait for pollLoop to exit so no goroutine touches handle anymore.
		<-db.pollerDone

		// Phase 2: take exclusive write lock, clear handle, and close/free in Rust.
		db.mu.Lock()
		h = db.handle
		db.handle = 0
		db.mu.Unlock()

		if h == 0 {
			return
		}
		var errPtr *byte
		var errLen uintptr
		rc := db.ffi.close(h, &errPtr, &errLen)
		buf := takeBuf(db.ffi, errPtr, errLen)
		if rc != 0 {
			closeErr = fmt.Errorf("dimedb: %s", string(buf))
		}
	})
	return closeErr
}
