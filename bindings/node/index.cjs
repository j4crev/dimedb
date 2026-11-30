"use strict";

const { existsSync } = require("node:fs");
const { join } = require("node:path");
const { randomBytes } = require("node:crypto");

function loadNative() {
  const candidates = [
    join(__dirname, `dimedb.${process.platform}-${process.arch}.node`),
    join(__dirname, "dimedb.node"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return require(candidate);
    }
  }
  throw new Error(
    `dimeDB native addon not found (checked: ${candidates.join(", ")}). Run "npm run build" in bindings/node first.`
  );
}

const native = loadNative();

function normalizeRequestId(requestId) {
  if (typeof requestId === "bigint") {
    if (requestId < 0n) {
      throw new RangeError("requestId must be non-negative");
    }
    return requestId.toString(10);
  }
  return requestId;
}

function normalizeWasmBytes(wasmBytes) {
  if (wasmBytes === undefined || wasmBytes === null) return undefined;
  return Buffer.isBuffer(wasmBytes) ? wasmBytes : Buffer.from(wasmBytes);
}

/**
 * Generates an RFC 9562 UUIDv7 string (48-bit Unix millisecond timestamp in the
 * top bits), compatible with dimeDB's `retryWindowMs` / `lookupWindowMs`.
 */
function uuidv7(nowMs = Date.now()) {
  const bytes = randomBytes(16);
  const ts = BigInt(Math.trunc(nowMs));
  bytes[0] = Number((ts >> 40n) & 0xffn);
  bytes[1] = Number((ts >> 32n) & 0xffn);
  bytes[2] = Number((ts >> 24n) & 0xffn);
  bytes[3] = Number((ts >> 16n) & 0xffn);
  bytes[4] = Number((ts >> 8n) & 0xffn);
  bytes[5] = Number(ts & 0xffn);
  bytes[6] = (bytes[6] & 0x0f) | 0x70; // version 7
  bytes[8] = (bytes[8] & 0x3f) | 0x80; // RFC 4122 variant
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

class DimeDB {
  #inner;

  constructor(inner) {
    this.#inner = inner;
  }

  static open(dir, options) {
    if (!options || typeof options !== "object") {
      throw new TypeError("options object with schemaPath or schemaToml is required");
    }
    const nativeOpts = {
      ...options,
      wasmBytes: normalizeWasmBytes(options.wasmBytes),
    };
    return new DimeDB(native.NativeDimeDb.open(dir, nativeOpts));
  }

  call(command, requestId, args = {}) {
    return this.#inner.call(command, normalizeRequestId(requestId), args);
  }

  callSync(command, requestId, args = {}) {
    return this.#inner.callSync(command, normalizeRequestId(requestId), args);
  }

  lookup(requestId) {
    return this.#inner.lookup(normalizeRequestId(requestId));
  }

  lookupSync(requestId) {
    return this.#inner.lookupSync(normalizeRequestId(requestId));
  }

  get(table, key) {
    return this.#inner.get(table, key);
  }

  list(table, options = {}) {
    const after = options.after === undefined ? null : options.after;
    const limit = options.limit === undefined ? null : options.limit;
    return this.#inner.list(table, after, limit);
  }

  find(table, field, value, options = {}) {
    const limit = options.limit === undefined ? null : options.limit;
    return this.#inner.find(table, field, value, limit);
  }

  hotSwap(wasmBytes) {
    return this.#inner.hotSwap(normalizeWasmBytes(wasmBytes));
  }

  backup(targetDir) {
    return this.#inner.backup(targetDir);
  }

  publishedSeq() {
    return this.#inner.publishedSeq();
  }

  stats() {
    return this.#inner.stats();
  }

  isStopped() {
    return this.#inner.isStopped();
  }

  close() {
    return this.#inner.close();
  }

  [Symbol.dispose]() {
    this.close();
  }
}

module.exports = { DimeDB, uuidv7 };
