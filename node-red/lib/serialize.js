"use strict";

const MAX_SAFE_BIGINT = 9007199254740991n; // Number.MAX_SAFE_INTEGER
const MIN_SAFE_BIGINT = -9007199254740991n; // Number.MIN_SAFE_INTEGER

function normalizeMode(mode) {
  if (mode === "string" || mode === "bigint" || mode === "safe") {
    return mode;
  }
  return "safe";
}

function formatBigInt(bi, mode) {
  if (mode === "bigint") return bi;
  if (mode === "string") return bi.toString();
  if (bi >= MIN_SAFE_BIGINT && bi <= MAX_SAFE_BIGINT) {
    return Number(bi);
  }
  return bi.toString();
}

function toBigIntSafe(bsonObj) {
  if (typeof bsonObj.toBigInt === "function") {
    return bsonObj.toBigInt();
  }
  return BigInt(bsonObj.toString());
}

function extractBinaryBytes(bsonBin) {
  const raw = bsonBin.buffer;
  if (raw instanceof Uint8Array || Buffer.isBuffer(raw)) {
    const len = typeof bsonBin.position === "number" ? bsonBin.position : raw.byteLength;
    return Buffer.from(raw.buffer, raw.byteOffset, Math.min(len, raw.byteLength));
  }
  if (typeof bsonBin.value === "function") {
    const v = bsonBin.value(true);
    if (v instanceof Uint8Array || Buffer.isBuffer(v)) {
      return Buffer.from(v);
    }
  }
  return Buffer.alloc(0);
}

function walk(value, mode, outboundHttp, ancestors) {
  if (value === null || value === undefined) {
    return value;
  }
  const t = typeof value;
  if (t === "bigint") {
    return outboundHttp ? value : formatBigInt(value, mode);
  }
  if (t !== "object") {
    return value;
  }

  // Built-ins that should not be recursively walked as plain objects.
  if (value instanceof Date) {
    return value;
  }
  if (value instanceof RegExp) {
    return outboundHttp ? value.toString() : value;
  }
  if (Buffer.isBuffer(value)) {
    return outboundHttp ? value.toString("base64") : value;
  }
  if (value instanceof Uint8Array) {
    return outboundHttp
      ? Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("base64")
      : value;
  }

  // Duck-type BSON types without adding a direct dependency on `bson`.
  const bsonType = value._bsontype;
  if (typeof bsonType === "string") {
    if (bsonType === "Long") {
      const bi = toBigIntSafe(value);
      return outboundHttp ? bi : formatBigInt(bi, mode);
    }
    if (bsonType === "Timestamp") {
      const bi = toBigIntSafe(value);
      return outboundHttp ? bi : formatBigInt(bi, mode);
    }
    if (bsonType === "Int32" || bsonType === "Double") {
      return Number(value.valueOf());
    }
    if (bsonType === "Decimal128" || bsonType === "ObjectId" || bsonType === "ObjectID" || bsonType === "UUID") {
      return value.toString();
    }
    if (bsonType === "BSONRegExp") {
      return outboundHttp
        ? { $regularExpression: { pattern: String(value.pattern || ""), options: String(value.options || "") } }
        : { pattern: String(value.pattern || ""), options: String(value.options || "") };
    }
    if (bsonType === "Binary") {
      const buf = extractBinaryBytes(value);
      return outboundHttp ? buf.toString("base64") : buf;
    }
  }

  if (ancestors.has(value)) {
    return "[Circular]";
  }

  ancestors.add(value);
  try {
    if (Array.isArray(value)) {
      const out = new Array(value.length);
      for (let i = 0; i < value.length; i++) {
        out[i] = walk(value[i], mode, outboundHttp, ancestors);
      }
      return out;
    }

    const out = {};
    const keys = Object.keys(value);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i];
      if (k === "__proto__" || k === "constructor" || k === "prototype") {
        continue;
      }
      const v = value[k];
      if (v === undefined && outboundHttp) {
        continue;
      }
      Object.defineProperty(out, k, {
        value: walk(v, mode, outboundHttp, ancestors),
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
    return out;
  } finally {
    ancestors.delete(value);
  }
}

/**
 * Recursively normalizes BigInt and BSON scalar wrapper types for Node-RED flows.
 * - "safe" (default): converts values within ±Number.MAX_SAFE_INTEGER to number, else string.
 * - "string": converts all bigint / Long / Timestamp values to decimal strings.
 * - "bigint": preserves native bigint (converting Long / Timestamp to bigint).
 */
function normalizeOutput(value, mode = "safe") {
  return walk(value, normalizeMode(mode), false, new WeakSet());
}

/**
 * Sanitizes outbound payloads before passing to LunaDBHttpClient (which uses JSON.stringify).
 * Converts unsafe BigInts/Longs to strings and safe ones to numbers, preventing TypeError.
 */
function sanitizeOutboundForHttp(value) {
  return walk(value, "safe", true, new WeakSet());
}

module.exports = {
  MAX_SAFE_BIGINT,
  MIN_SAFE_BIGINT,
  normalizeMode,
  normalizeOutput,
  sanitizeOutboundForHttp,
};
