"use strict";

const { normalizeMode, normalizeOutput } = require("./lib/serialize");

const RESUME_CONTEXT_KEY = "lunadb_resume_state";
const VALID_OPS = new Set(["insert", "update", "delete", "collection_drop"]);
const DEFAULT_BACKOFF_BASE_MS = 1000;
const MAX_BACKOFF_MS = 30000;

function parseList(raw, validSet) {
  let list = [];
  if (Array.isArray(raw)) {
    list = raw;
  } else if (typeof raw === "string") {
    const trimmed = raw.trim();
    if (!trimmed) return [];
    if (trimmed.startsWith("[")) {
      try {
        const parsed = JSON.parse(trimmed);
        if (Array.isArray(parsed)) list = parsed;
      } catch {
        list = trimmed.split(",");
      }
    } else {
      list = trimmed.split(",");
    }
  }
  const out = [];
  for (const item of list) {
    const s = String(item || "").trim();
    if (!s) continue;
    if (validSet && !validSet.has(s)) continue;
    if (!out.includes(s)) out.push(s);
  }
  return out;
}

function readContextAsync(node, key) {
  const ctx = node.context && node.context();
  if (!ctx || typeof ctx.get !== "function") {
    return Promise.resolve(undefined);
  }
  if (ctx.get.length >= 2) {
    return new Promise((resolve, reject) => {
      ctx.get(key, (err, val) => {
        if (err) reject(err);
        else resolve(val);
      });
    });
  }
  return Promise.resolve(ctx.get(key));
}

function writeContextAsync(node, key, val) {
  const ctx = node.context && node.context();
  if (!ctx || typeof ctx.set !== "function") {
    return Promise.resolve();
  }
  if (ctx.set.length >= 3) {
    return new Promise((resolve, reject) => {
      ctx.set(key, val, (err) => {
        if (err) reject(err);
        else resolve();
      });
    });
  }
  return Promise.resolve(ctx.set(key, val));
}

function sleepAbortable(ms, signal) {
  if (signal && signal.aborted) {
    return Promise.resolve(false);
  }
  return new Promise((resolve) => {
    let settled = false;
    const finish = (ok) => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener("abort", onAbort);
      resolve(ok);
    };
    const onAbort = () => finish(false);
    const timer = setTimeout(() => finish(true), ms);
    if (typeof timer.unref === "function") timer.unref();
    if (signal) signal.addEventListener("abort", onAbort, { once: true });
  });
}

function isFatalAuthOrTenantError(err) {
  const code = err && typeof err.code === "string" ? err.code : "";
  return code === "ERR_AUTH_INVALID" || code === "ERR_TENANT_SUSPENDED";
}

module.exports = function (RED) {
  function LunaDBWatchNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    node.server = RED.nodes.getNode(config.server);
    node.collections = parseList(config.collections);
    node.operations = parseList(config.operations, VALID_OPS);
    node.fullDocument =
      config.fullDocument === "always" || config.fullDocument === "omit"
        ? config.fullDocument
        : "default";
    node.heartbeatMs =
      Number(config.heartbeatMs) > 0 ? Math.floor(Number(config.heartbeatMs)) : 15000;
    node.httpFormat = config.httpFormat === "ndjson" ? "ndjson" : "sse";
    node.persistResumeToken = config.persistResumeToken !== false;
    node.resetOnExpiredToken = Boolean(config.resetOnExpiredToken);
    node.bigIntMode =
      config.bigIntMode === "safe" || config.bigIntMode === "string" || config.bigIntMode === "bigint"
        ? config.bigIntMode
        : "";

    const backoffBaseMs =
      typeof config._backoffBaseMs === "number" && config._backoffBaseMs > 0
        ? config._backoffBaseMs
        : DEFAULT_BACKOFF_BASE_MS;

    let stopped = false;
    let activeAbort = null;
    let activeStream = null;
    let connectedTimer = null;

    function clearConnectedTimer() {
      if (connectedTimer) {
        clearTimeout(connectedTimer);
        connectedTimer = null;
      }
    }

    async function stopActiveStream() {
      clearConnectedTimer();
      const ac = activeAbort;
      const st = activeStream;
      activeAbort = null;
      activeStream = null;
      if (ac) {
        try {
          ac.abort(new Error("Watch node stopped"));
        } catch {
          // ignore
        }
      }
      if (st && typeof st.close === "function") {
        let timer = null;
        try {
          await Promise.race([
            Promise.resolve(st.close()).catch(() => undefined),
            new Promise((resolve) => {
              timer = setTimeout(resolve, 1500);
              if (typeof timer.unref === "function") timer.unref();
            }),
          ]);
        } finally {
          if (timer) clearTimeout(timer);
        }
      }
    }

    const closeHook = () => {
      stopped = true;
      return stopActiveStream();
    };

    if (!node.server || typeof node.server.acquireClient !== "function") {
      node.status({ fill: "red", shape: "ring", text: "no config" });
      node.error(new Error("No lunadb-config server node configured"));
      node.on("close", (_removed, done) => {
        if (typeof done === "function") done();
      });
      return;
    }

    if (typeof node.server.registerUser === "function") {
      node.server.registerUser(node.id, closeHook);
    }

    const runSupervisor = async () => {
      let attempt = 0;
      let resumeToken = null;
      let lastTerm = 0;
      let lastLsn = 0;

      if (node.persistResumeToken) {
        try {
          const saved = await readContextAsync(node, RESUME_CONTEXT_KEY);
          if (saved && typeof saved.resumeToken === "string" && saved.resumeToken.length > 0) {
            resumeToken = saved.resumeToken;
            lastTerm = Number(saved.term || 0);
            lastLsn = Number(saved.lsn || 0);
          }
        } catch (ctxErr) {
          node.warn(`Failed to load persisted resume token: ${ctxErr.message}`);
        }
      }

      const transport = node.server.transport === "http" ? "http" : "l4";
      const bigIntMode = normalizeMode(
        node.bigIntMode || node.server.bigIntMode || "safe",
      );

      while (!stopped) {
        const ac = new AbortController();
        activeAbort = ac;

        if (attempt === 0) {
          node.status({ fill: "blue", shape: "ring", text: "connecting..." });
        } else {
          node.status({
            fill: "yellow",
            shape: "ring",
            text: `reconnecting (attempt ${attempt})`,
          });
        }

        try {
          const client = await node.server.acquireClient();
          if (stopped || ac.signal.aborted) break;

          const watchOpts = {
            fullDocument: node.fullDocument,
            heartbeatMs: node.heartbeatMs,
            autoReconnect: false,
            signal: ac.signal,
          };
          if (node.collections.length > 0) watchOpts.collections = node.collections;
          if (node.operations.length > 0) watchOpts.operations = node.operations;
          if (resumeToken) watchOpts.resumeAfter = resumeToken;
          if (transport === "http") watchOpts.format = node.httpFormat;

          const stream = client.watch(watchOpts);
          activeStream = stream;

          let connectedMarked = false;
          const markConnected = () => {
            if (connectedMarked || stopped || activeStream !== stream) return;
            connectedMarked = true;
            attempt = 0;
            clearConnectedTimer();
            node.status({ fill: "green", shape: "dot", text: "connected" });
          };

          if (stream.ready && typeof stream.ready.then === "function") {
            stream.ready.then(markConnected, () => undefined);
          } else if (transport === "http") {
            connectedTimer = setTimeout(markConnected, 100);
            if (typeof connectedTimer.unref === "function") connectedTimer.unref();
          }

          for await (const ev of stream) {
            if (stopped || ac.signal.aborted) break;
            markConnected();

            if (ev && typeof ev.id === "string" && ev.id.length > 0) {
              resumeToken = ev.id;
              lastTerm = Number(ev.term || 0);
              lastLsn = Number(ev.lsn || 0);
            } else if (stream.lastResumeToken) {
              resumeToken = stream.lastResumeToken;
            }

            if (node.persistResumeToken && resumeToken) {
              try {
                await writeContextAsync(node, RESUME_CONTEXT_KEY, {
                  resumeToken,
                  term: lastTerm,
                  lsn: lastLsn,
                  updatedAt: Date.now(),
                });
              } catch (ctxErr) {
                node.warn(`Failed to persist resume token: ${ctxErr.message}`);
              }
            }

            const normalizedEv = normalizeOutput(ev, bigIntMode);
            node.send({
              payload: normalizedEv,
              topic: `${ev.collection}/${ev.operation_type}`,
              lunadb: {
                id: ev.id,
                collection: ev.collection,
                operation: ev.operation_type,
                documentKey: ev.document_key,
                term: Number(ev.term || 0),
                lsn: Number(ev.lsn || 0),
                clusterId: ev.cluster_id,
              },
            });
          }

          clearConnectedTimer();
          if (stream.lastResumeToken && stream.lastResumeToken !== resumeToken) {
            resumeToken = stream.lastResumeToken;
            if (node.persistResumeToken) {
              await writeContextAsync(node, RESUME_CONTEXT_KEY, {
                resumeToken,
                term: lastTerm,
                lsn: lastLsn,
                updatedAt: Date.now(),
              }).catch(() => undefined);
            }
          }

          if (stopped) break;
          // Clean EOF without caller stop — treat as transient drop and reconnect.
          attempt += 1;
        } catch (err) {
          clearConnectedTimer();
          if (stopped) break;

          const code = err && typeof err.code === "string" ? err.code : "";
          if (code === "ERR_RESUME_TOKEN_EXPIRED") {
            if (node.resetOnExpiredToken) {
              resumeToken = null;
              lastTerm = 0;
              lastLsn = 0;
              if (node.persistResumeToken) {
                await writeContextAsync(node, RESUME_CONTEXT_KEY, undefined).catch(() => undefined);
              }
              node.warn("Resume token expired; restarting from live tail");
              attempt = 0;
              continue;
            }
            node.status({ fill: "red", shape: "ring", text: "token expired" });
            node.error(err);
            break;
          }

          if (isFatalAuthOrTenantError(err)) {
            node.status({ fill: "red", shape: "ring", text: code });
            node.error(err);
            break;
          }

          attempt += 1;
        } finally {
          clearConnectedTimer();
          if (activeStream) {
            const st = activeStream;
            activeStream = null;
            await Promise.resolve(st.close && st.close()).catch(() => undefined);
          }
          if (activeAbort === ac) {
            activeAbort = null;
          }
        }

        if (stopped) break;

        node.status({
          fill: "yellow",
          shape: "ring",
          text: `reconnecting (attempt ${attempt})`,
        });
        const exp = Math.min(backoffBaseMs * Math.pow(2, Math.max(0, attempt - 1)), MAX_BACKOFF_MS);
        const jitter = Math.floor(Math.random() * Math.max(1, Math.floor(exp * 0.2)));
        const delayMs = Math.min(exp + jitter, MAX_BACKOFF_MS);

        const waitAc = new AbortController();
        activeAbort = waitAc;
        const ok = await sleepAbortable(delayMs, waitAc.signal);
        if (activeAbort === waitAc) activeAbort = null;
        if (!ok || stopped) break;
      }
    };

    const loopPromise = runSupervisor().catch((err) => {
      if (!stopped) {
        node.status({ fill: "red", shape: "ring", text: "error" });
        node.error(err);
      }
    });

    node.on("close", (removed, done) => {
      stopped = true;
      if (node.server && typeof node.server.unregisterUser === "function") {
        node.server.unregisterUser(node.id);
      }
      stopActiveStream()
        .then(() =>
          Promise.race([
            loopPromise,
            new Promise((resolve) => {
              const t = setTimeout(resolve, 1500);
              if (typeof t.unref === "function") t.unref();
            }),
          ]),
        )
        .then(async () => {
          if (removed === true) {
            await writeContextAsync(node, RESUME_CONTEXT_KEY, undefined).catch(() => undefined);
          }
        })
        .finally(() => {
          if (typeof done === "function") done();
        });
    });
  }

  RED.nodes.registerType("lunadb-watch", LunaDBWatchNode);
};
