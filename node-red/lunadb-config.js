"use strict";

const { loadL4Sdk, loadHttpSdk } = require("./lib/sdk-loader");
const { normalizeMode } = require("./lib/serialize");

const CLOSE_HOOK_TIMEOUT_MS = 2000;

function withTimeout(promise, ms) {
  let timer = null;
  const timeout = new Promise((resolve) => {
    timer = setTimeout(resolve, ms);
    if (typeof timer.unref === "function") timer.unref();
  });
  return Promise.race([
    Promise.resolve(promise).catch(() => undefined),
    timeout,
  ]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

function parsePositiveInt(val, fallback) {
  const n = Number(val);
  if (Number.isFinite(n) && n > 0) return Math.floor(n);
  return fallback;
}

module.exports = function (RED) {
  function LunaDBConfigNode(config) {
    RED.nodes.createNode(this, config);
    const node = this;

    node.name = config.name || "";
    node.transport = config.transport === "http" ? "http" : "l4";
    node.host = (config.host || "").trim();
    node.port = parsePositiveInt(config.port, 5876);
    node.database = (config.database || "default").trim();
    node.baseUrl = (config.baseUrl || "").trim();
    node.endpoint = (config.endpoint || "").trim();
    node.servername = (config.servername || "").trim();
    node.rejectUnauthorized = config.rejectUnauthorized !== false && config.rejectUnauthorized !== "false";
    node.poolSize = parsePositiveInt(config.poolSize, 10);
    node.defaultTimeoutMs = parsePositiveInt(config.defaultTimeoutMs, 15000);
    node.defaultReadPreference =
      config.defaultReadPreference === "secondaryPreferred" ? "secondaryPreferred" : "primary";
    node.bigIntMode = normalizeMode(config.bigIntMode);

    let epoch = 0;
    let closing = false;
    let clientPromise = null;
    let clientInstance = null;
    const users = new Map();

    node.registerUser = function registerUser(userId, closeHook) {
      if (closing) return;
      users.set(userId, typeof closeHook === "function" ? closeHook : () => {});
    };

    node.unregisterUser = function unregisterUser(userId) {
      users.delete(userId);
    };

    function safeCloseClient(client) {
      if (client && typeof client.close === "function") {
        try {
          client.close();
        } catch {
          // Ignore close errors during teardown
        }
      }
    }

    async function buildClient(myEpoch) {
      const creds = node.credentials || {};
      const username = creds.username || undefined;
      const password = creds.password || undefined;
      const token = creds.token || undefined;

      if (node.transport === "http") {
        if (!node.baseUrl) {
          throw new Error("LunaDB Edge HTTPS requires a non-empty Base URL");
        }
        const { LunaDBHttpClient } = await loadHttpSdk();
        if (closing || myEpoch !== epoch) {
          throw new Error("LunaDB config node is closing");
        }
        const client = new LunaDBHttpClient({
          baseUrl: node.baseUrl,
          endpoint: node.endpoint || undefined,
          username,
          password,
          token,
          defaultTimeoutMs: node.defaultTimeoutMs,
          readPreference: node.defaultReadPreference,
          useBigInt64: true,
        });
        return client;
      }

      const { LunaDBClient } = await loadL4Sdk();
      if (closing || myEpoch !== epoch) {
        throw new Error("LunaDB config node is closing");
      }

      const commonOverrides = {
        bsonDeserializeOptions: { useBigInt64: true },
      };
      const hasUri = Boolean(creds.uri && String(creds.uri).trim());
      const uriStr = hasUri ? String(creds.uri).trim() : "";
      if (!hasUri || !/[?&]requestTimeout(Ms)?=/i.test(uriStr)) {
        commonOverrides.requestTimeoutMs = node.defaultTimeoutMs;
      }
      if (!hasUri || !/[?&]readPreference=/i.test(uriStr)) {
        commonOverrides.readPreference = node.defaultReadPreference;
      }
      if (creds.ca && String(creds.ca).trim()) {
        commonOverrides.ca = String(creds.ca).replace(/\\n/g, "\n");
      }
      if (node.servername) {
        commonOverrides.servername = node.servername;
      }
      if (!node.rejectUnauthorized) {
        commonOverrides.rejectUnauthorized = false;
      }

      let client;
      if (hasUri) {
        // Let explicit URI poolSize win unless omitted
        if (!/[?&]poolSize=/i.test(uriStr) && node.poolSize > 0) {
          commonOverrides.poolSize = node.poolSize;
        }
        client = LunaDBClient.fromURI(uriStr, commonOverrides);
      } else {
        if (!node.host) {
          throw new Error("LunaDB Persistent TLS (L4) requires a host or connection URI");
        }
        client = new LunaDBClient({
          host: node.host,
          port: node.port,
          database: node.database || "default",
          username,
          password,
          token,
          poolSize: node.poolSize,
          ...commonOverrides,
        });
      }

      if (closing || myEpoch !== epoch) {
        safeCloseClient(client);
        throw new Error("LunaDB config node is closing");
      }

      try {
        await client.connect({ timeoutMs: node.defaultTimeoutMs });
      } catch (err) {
        safeCloseClient(client);
        throw err;
      }

      if (closing || myEpoch !== epoch) {
        safeCloseClient(client);
        throw new Error("LunaDB config node is closing");
      }

      return client;
    }

    node.acquireClient = function acquireClient() {
      if (closing) {
        return Promise.reject(new Error("LunaDB config node is closing"));
      }
      if (clientInstance) {
        return Promise.resolve(clientInstance);
      }
      if (!clientPromise) {
        const myEpoch = epoch;
        const p = buildClient(myEpoch).then(
          (client) => {
            if (closing || myEpoch !== epoch) {
              safeCloseClient(client);
              throw new Error("LunaDB config node is closing");
            }
            clientInstance = client;
            return client;
          },
          (err) => {
            if (clientPromise === p) {
              clientPromise = null;
            }
            throw err;
          },
        );
        clientPromise = p;
      }
      return clientPromise;
    };

    node.getStateSnapshot = function getStateSnapshot() {
      return {
        closing,
        epoch,
        connected: Boolean(clientInstance),
        userCount: users.size,
      };
    };

    node.on("close", (_removed, done) => {
      closing = true;
      epoch += 1;

      const hooks = Array.from(users.values());
      users.clear();

      const pendingClient = clientInstance;
      const pendingPromise = !pendingClient ? clientPromise : null;
      clientInstance = null;
      clientPromise = null;

      const hookWork = Promise.allSettled(
        hooks.map((fn) => {
          try {
            return Promise.resolve(fn());
          } catch {
            return Promise.resolve();
          }
        }),
      );

      const closeWork = (async () => {
        await withTimeout(hookWork, CLOSE_HOOK_TIMEOUT_MS);
        if (pendingClient) {
          safeCloseClient(pendingClient);
        }
        if (pendingPromise) {
          await withTimeout(
            pendingPromise.then(
              (lateClient) => safeCloseClient(lateClient),
              () => undefined,
            ),
            CLOSE_HOOK_TIMEOUT_MS,
          );
        }
      })();

      closeWork.finally(() => {
        if (typeof done === "function") done();
      });
    });
  }

  RED.nodes.registerType("lunadb-config", LunaDBConfigNode, {
    credentials: {
      uri: { type: "password" },
      username: { type: "text" },
      password: { type: "password" },
      token: { type: "password" },
      ca: { type: "password" },
    },
  });
};
