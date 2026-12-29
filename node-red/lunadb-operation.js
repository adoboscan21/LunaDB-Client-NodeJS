"use strict";

const { normalizeMode, normalizeOutput, sanitizeOutboundForHttp } = require("./lib/serialize");

const ALLOWED_OPERATIONS = new Set([
  // Point operations
  "get",
  "mget",
  "set",
  "update",
  "mutate",
  "delete",
  // Batch operations
  "setMany",
  "updateMany",
  "deleteMany",
  "updateWhere",
  "deleteWhere",
  // Queries & analytics
  "query",
  "queryPage",
  "rollupQuery",
  "rollupList",
  "rollupCreate",
  "rollupDelete",
  // Collections, indexes, schema & stats
  "collectionList",
  "collectionCreate",
  "collectionDelete",
  "indexList",
  "indexCreateEx",
  "indexDelete",
  "schemaGet",
  "schemaSet",
  "analyze",
  // HTTP-only
  "health",
]);

function parseMaybeJson(val, label) {
  if (val === undefined || val === null || val === "") {
    return undefined;
  }
  if (typeof val === "string") {
    try {
      return JSON.parse(val);
    } catch (err) {
      throw new Error(`Invalid JSON in ${label}: ${err.message}`);
    }
  }
  return val;
}

function makeError(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

function normalizeAck(res) {
  const out = { ok: true };
  if (res && typeof res.message === "string" && res.message.length > 0) {
    out.message = res.message;
  }
  if (res && typeof res.commitLsn === "number" && res.commitLsn > 0) {
    out.commitLsn = res.commitLsn;
  }
  return out;
}

function normalizeIndexList(res, transport) {
  if (transport === "http") {
    return {
      indexes: Array.isArray(res && res.indexes) ? res.indexes : [],
      indexSpecs: Array.isArray(res && res.indexSpecs) ? res.indexSpecs : [],
    };
  }
  return {
    indexes: Array.isArray(res) ? Array.from(res) : [],
    indexSpecs: res && Array.isArray(res.specs) ? res.specs : [],
  };
}

function requireCollection(col, op) {
  if (!col || typeof col !== "string") {
    throw makeError("ERR_MISSING_COLLECTION", `Operation '${op}' requires a collection name (node config or msg.collection)`);
  }
  return col;
}

function requireKey(key, op) {
  if (typeof key !== "string" || key.length === 0) {
    throw makeError("ERR_MISSING_KEY", `Operation '${op}' requires a document key (node config or msg.key)`);
  }
  return key;
}

module.exports = function (RED) {
  function LunaDBOperationNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    node.server = RED.nodes.getNode(config.server);
    node.operation = config.operation || "get";
    node.collection = (config.collection || "").trim();
    node.key = typeof config.key === "string" ? config.key : "";
    node.rollupName = (config.rollupName || "").trim();
    node.readPreference =
      config.readPreference === "secondaryPreferred" || config.readPreference === "primary"
        ? config.readPreference
        : "";
    node.timeoutMs = Number(config.timeoutMs) > 0 ? Math.floor(Number(config.timeoutMs)) : 0;
    node.bigIntMode =
      config.bigIntMode === "safe" || config.bigIntMode === "string" || config.bigIntMode === "bigint"
        ? config.bigIntMode
        : "";

    const inFlight = new Set();

    const closeHook = () => {
      for (const ac of inFlight) {
        try {
          ac.abort(makeError("ERR_ABORTED", "Node closing"));
        } catch {
          // ignore
        }
      }
      inFlight.clear();
    };

    if (node.server && typeof node.server.registerUser === "function") {
      node.server.registerUser(node.id, closeHook);
    }

    node.on("close", (_removed, done) => {
      if (node.server && typeof node.server.unregisterUser === "function") {
        node.server.unregisterUser(node.id);
      }
      closeHook();
      if (typeof done === "function") done();
    });

    node.on("input", async (msg, send, done) => {
      const safeSend =
        typeof send === "function"
          ? send
          : (...args) => {
              node.send(...args);
            };
      const safeDone =
        typeof done === "function"
          ? done
          : (err) => {
              if (err) node.error(err, msg);
            };

      const startMs = Date.now();
      const op = String(msg.operation || node.operation || "").trim();

      if (!ALLOWED_OPERATIONS.has(op)) {
        const err = makeError(
          "ERR_UNSUPPORTED_OPERATION",
          `Unsupported or disallowed LunaDB operation '${op}'`,
        );
        node.status({ fill: "red", shape: "ring", text: err.code });
        msg.lunadbError = { code: err.code, retryable: false };
        safeDone(err);
        return;
      }

      if (!node.server || typeof node.server.acquireClient !== "function") {
        const err = makeError("ERR_CONFIG_MISSING", "No lunadb-config server node configured");
        node.status({ fill: "red", shape: "ring", text: "no config" });
        msg.lunadbError = { code: err.code, retryable: false };
        safeDone(err);
        return;
      }

      const transport = node.server.transport === "http" ? "http" : "l4";
      if (op === "health" && transport !== "http") {
        const err = makeError(
          "ERR_TRANSPORT_UNSUPPORTED",
          "Operation 'health' is only supported with Edge HTTPS (./http) transport.",
        );
        node.status({ fill: "red", shape: "ring", text: "http only" });
        msg.lunadbError = { code: err.code, retryable: false };
        safeDone(err);
        return;
      }

      const ac = new AbortController();
      inFlight.add(ac);
      node.status({ fill: "blue", shape: "dot", text: `${op}...` });

      try {
        const client = await node.server.acquireClient();

        const collection = String(msg.collection || node.collection || "").trim();
        const key =
          msg.key !== undefined && msg.key !== null ? String(msg.key) : node.key;
        const rollupName = String(msg.rollupName || node.rollupName || "").trim();
        const readPref =
          msg.readPreference === "secondaryPreferred" || msg.readPreference === "primary"
            ? msg.readPreference
            : node.readPreference || undefined;
        const minLsn =
          typeof msg.minLsn === "number" && Number.isFinite(msg.minLsn) && msg.minLsn > 0
            ? Math.floor(msg.minLsn)
            : undefined;
        const timeoutMs =
          typeof msg.timeoutMs === "number" && msg.timeoutMs > 0
            ? Math.floor(msg.timeoutMs)
            : node.timeoutMs > 0
              ? node.timeoutMs
              : undefined;
        const bigIntMode = normalizeMode(
          msg.bigIntMode || node.bigIntMode || node.server.bigIntMode || "safe",
        );

        const opOpts = { signal: ac.signal };
        if (timeoutMs) opOpts.timeoutMs = timeoutMs;
        if (readPref) opOpts.readPreference = readPref;
        if (minLsn) opOpts.minLsn = minLsn;

        const prep = (val) => (transport === "http" ? sanitizeOutboundForHttp(val) : val);
        const meta = { operation: op };
        if (collection) meta.collection = collection;

        let outPayload;

        switch (op) {
          case "health": {
            outPayload = await client.health(opOpts);
            break;
          }
          case "collectionList": {
            outPayload = await client.collectionList(opOpts);
            break;
          }
          case "collectionCreate": {
            const col = requireCollection(collection, op);
            const res = await client.collectionCreate(col, opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "collectionDelete": {
            const col = requireCollection(collection, op);
            const res = await client.collectionDelete(col, opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "indexList": {
            const col = requireCollection(collection, op);
            const res = await client.collectionIndexList(col, opOpts);
            outPayload = normalizeIndexList(res, transport);
            break;
          }
          case "indexCreateEx": {
            const col = requireCollection(collection, op);
            const spec = parseMaybeJson(msg.payload, "msg.payload");
            if (!spec || typeof spec !== "object") {
              throw makeError("ERR_INVALID_PAYLOAD", "indexCreateEx requires an IndexSpec object in msg.payload");
            }
            const res = await client.collectionIndexCreateEx(col, prep(spec), opOpts);
            outPayload = transport === "l4" && res && res.data !== undefined ? res.data : res;
            break;
          }
          case "indexDelete": {
            const col = requireCollection(collection, op);
            const field = String(msg.key || (typeof msg.payload === "string" ? msg.payload : "") || node.key).trim();
            if (!field) {
              throw makeError("ERR_MISSING_KEY", "indexDelete requires an index name/field in msg.key or msg.payload");
            }
            const res = await client.collectionIndexDelete(col, field, opOpts);
            outPayload = normalizeAck(res);
            break;
          }
          case "schemaGet": {
            const col = requireCollection(collection, op);
            outPayload = await client.collectionSchemaGet(col, opOpts);
            break;
          }
          case "schemaSet": {
            const col = requireCollection(collection, op);
            const schema = msg.payload === null ? null : parseMaybeJson(msg.payload, "msg.payload");
            const res = await client.collectionSchemaSet(col, schema === null ? null : prep(schema), opOpts);
            outPayload = normalizeAck(res);
            break;
          }
          case "analyze": {
            const col = requireCollection(collection, op);
            outPayload = await client.collectionAnalyze(col, opOpts);
            break;
          }
          case "get": {
            const col = requireCollection(collection, op);
            const docKey = requireKey(key || (typeof msg.payload === "string" ? msg.payload : ""), op);
            const res = await client.collectionItemGet(col, docKey, opOpts);
            meta.found = Boolean(res && res.found);
            outPayload = res && res.found ? res.value : null;
            break;
          }
          case "mget": {
            const col = requireCollection(collection, op);
            const keys = Array.isArray(msg.keys)
              ? msg.keys
              : Array.isArray(msg.payload)
                ? msg.payload
                : null;
            if (!keys) {
              throw makeError("ERR_INVALID_PAYLOAD", "mget requires an array of keys in msg.keys or msg.payload");
            }
            const res = await client.collectionItemGetMany(col, keys.map(String), opOpts);
            outPayload = res.documents;
            meta.missing = res.missing;
            meta.results = res.results;
            break;
          }
          case "set": {
            const col = requireCollection(collection, op);
            const doc = parseMaybeJson(msg.payload, "msg.payload");
            if (!doc || typeof doc !== "object" || Array.isArray(doc)) {
              throw makeError("ERR_INVALID_PAYLOAD", "set requires a document object in msg.payload");
            }
            outPayload = await client.collectionItemSet(col, prep(doc), key || "", opOpts);
            break;
          }
          case "update": {
            const col = requireCollection(collection, op);
            const docKey = requireKey(key, op);
            const patch = parseMaybeJson(msg.payload, "msg.payload");
            if (!patch || typeof patch !== "object" || Array.isArray(patch)) {
              throw makeError("ERR_INVALID_PAYLOAD", "update requires a patch/operator object in msg.payload");
            }
            const res = await client.collectionItemUpdate(col, docKey, prep(patch), opOpts);
            if (transport === "l4") {
              outPayload = res && res.data !== undefined ? res.data : null;
              if (res && typeof res.commitLsn === "number" && res.commitLsn > 0) {
                meta.commitLsn = res.commitLsn;
              }
              if (res && typeof res.message === "string" && res.message) {
                meta.message = res.message;
              }
            } else {
              outPayload = res;
            }
            break;
          }
          case "mutate": {
            const col = requireCollection(collection, op);
            const update = parseMaybeJson(msg.payload, "msg.payload");
            if (!update || typeof update !== "object" || Array.isArray(update)) {
              throw makeError("ERR_INVALID_PAYLOAD", "mutate requires an update object in msg.payload");
            }
            const mutateOpts = { ...opOpts };
            const extra = msg.mutateOptions && typeof msg.mutateOptions === "object" ? msg.mutateOptions : null;
            if (extra) {
              if (extra.condition) mutateOpts.condition = prep(extra.condition);
              if (extra.upsert) mutateOpts.upsert = true;
              if (extra.returnDocument) mutateOpts.returnDocument = extra.returnDocument;
            }
            const res = await client.collectionItemMutate(col, key || "", prep(update), mutateOpts);
            outPayload = res.value;
            meta.matched = Boolean(res.matched);
            meta.modified = Boolean(res.modified);
            meta.upserted = Boolean(res.upserted);
            meta.exists = Boolean(res.exists);
            meta.key = res.key;
            if (typeof res.commitLsn === "number" && res.commitLsn > 0) {
              meta.commitLsn = res.commitLsn;
            }
            break;
          }
          case "delete": {
            const col = requireCollection(collection, op);
            const docKey = requireKey(key || (typeof msg.payload === "string" ? msg.payload : ""), op);
            const res = await client.collectionItemDelete(col, docKey, opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "setMany": {
            const col = requireCollection(collection, op);
            if (!Array.isArray(msg.payload)) {
              throw makeError("ERR_INVALID_PAYLOAD", "setMany requires an array of documents in msg.payload");
            }
            const res = await client.collectionItemSetMany(col, prep(msg.payload), opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "updateMany": {
            const col = requireCollection(collection, op);
            if (!Array.isArray(msg.payload)) {
              throw makeError("ERR_INVALID_PAYLOAD", "updateMany requires an array of { _id, patch } items in msg.payload");
            }
            const res = await client.collectionItemUpdateMany(col, prep(msg.payload), opOpts);
            outPayload = normalizeAck(res);
            if (Array.isArray(res && res.failedKeys)) {
              meta.failedKeys = res.failedKeys;
              outPayload.failedKeys = res.failedKeys;
            }
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "deleteMany": {
            const col = requireCollection(collection, op);
            const keys = Array.isArray(msg.keys)
              ? msg.keys
              : Array.isArray(msg.payload)
                ? msg.payload
                : null;
            if (!keys) {
              throw makeError("ERR_INVALID_PAYLOAD", "deleteMany requires an array of keys in msg.keys or msg.payload");
            }
            const res = await client.collectionItemDeleteMany(col, keys.map(String), opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "updateWhere": {
            const col = requireCollection(collection, op);
            let q;
            let patch;
            if (msg.query !== undefined) {
              q = parseMaybeJson(msg.query, "msg.query");
              patch = parseMaybeJson(msg.payload, "msg.payload");
            } else if (msg.payload && typeof msg.payload === "object") {
              q = msg.payload.query;
              patch = msg.payload.patch;
            }
            if (!q || typeof q !== "object" || !patch || typeof patch !== "object") {
              throw makeError("ERR_INVALID_PAYLOAD", "updateWhere requires msg.query + msg.payload patch (or { query, patch } in msg.payload)");
            }
            const res = await client.collectionUpdateWhere(col, prep(q), prep(patch), opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "deleteWhere": {
            const col = requireCollection(collection, op);
            const q = parseMaybeJson(msg.query !== undefined ? msg.query : msg.payload, "query");
            if (!q || typeof q !== "object") {
              throw makeError("ERR_INVALID_PAYLOAD", "deleteWhere requires a query object in msg.query or msg.payload");
            }
            const res = await client.collectionDeleteWhere(col, prep(q), opOpts);
            outPayload = normalizeAck(res);
            if (outPayload.commitLsn) meta.commitLsn = outPayload.commitLsn;
            break;
          }
          case "query": {
            const col = requireCollection(collection, op);
            const q = parseMaybeJson(msg.query !== undefined ? msg.query : msg.payload, "query") || {};
            outPayload = await client.collectionQuery(col, prep(q), opOpts);
            break;
          }
          case "queryPage": {
            const col = requireCollection(collection, op);
            const q = parseMaybeJson(msg.query !== undefined ? msg.query : msg.payload, "query") || {};
            const page = await client.collectionQueryPage(col, prep(q), opOpts);
            outPayload = page.results;
            meta.nextCursor = page.nextCursor;
            break;
          }
          case "rollupList": {
            const col = requireCollection(collection, op);
            outPayload = await client.rollupList(col, opOpts);
            break;
          }
          case "rollupCreate": {
            const col = requireCollection(collection, op);
            const spec = parseMaybeJson(msg.payload, "msg.payload");
            if (!spec || typeof spec !== "object") {
              throw makeError("ERR_INVALID_PAYLOAD", "rollupCreate requires a RollupSpec object in msg.payload");
            }
            outPayload = await client.rollupCreate(col, prep(spec), opOpts);
            break;
          }
          case "rollupDelete": {
            const col = requireCollection(collection, op);
            const name = rollupName || (typeof msg.payload === "string" ? msg.payload : "");
            if (!name) {
              throw makeError("ERR_MISSING_KEY", "rollupDelete requires a rollup name (node config, msg.rollupName, or msg.payload)");
            }
            const res = await client.rollupDelete(col, name, opOpts);
            outPayload = normalizeAck(res);
            break;
          }
          case "rollupQuery": {
            const col = requireCollection(collection, op);
            const name =
              rollupName ||
              (msg.payload && typeof msg.payload === "object" && typeof msg.payload.name === "string"
                ? msg.payload.name
                : "");
            if (!name) {
              throw makeError("ERR_MISSING_KEY", "rollupQuery requires a rollup name (node config or msg.rollupName)");
            }
            const reqBody =
              parseMaybeJson(
                msg.query !== undefined
                  ? msg.query
                  : msg.payload && typeof msg.payload === "object" && msg.payload.query
                    ? msg.payload.query
                    : msg.payload,
                "rollup query",
              ) || {};
            outPayload = await client.rollupQuery(col, name, prep(reqBody), opOpts);
            break;
          }
        }

        msg.payload = normalizeOutput(outPayload, bigIntMode);
        msg.lunadb = normalizeOutput(meta, bigIntMode);
        const elapsed = Date.now() - startMs;
        node.status({ fill: "green", shape: "dot", text: `${op} ok (${elapsed}ms)` });
        safeSend(msg);
        safeDone();
      } catch (err) {
        const code = err && typeof err.code === "string" && err.code ? err.code : "ERR_LUNADB";
        const errInfo = {
          code,
          retryable: Boolean(err && err.retryable),
        };
        if (err && typeof err.statusCode === "number") errInfo.statusCode = err.statusCode;
        if (err && typeof err.httpStatus === "number") errInfo.httpStatus = err.httpStatus;
        msg.lunadbError = errInfo;
        node.status({ fill: "red", shape: "ring", text: code });
        safeDone(err);
      } finally {
        inFlight.delete(ac);
      }
    });
  }

  RED.nodes.registerType("lunadb-operation", LunaDBOperationNode);
};
