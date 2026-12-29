"use strict";

let l4Promise = null;
let httpPromise = null;
let overrideLoader = null;

/**
 * Lazily imports the ESM L4 TLS SDK (`lunadb-client.js`) from CommonJS.
 * Cached across all Node-RED nodes in the runtime.
 */
async function loadL4Sdk() {
  if (overrideLoader && typeof overrideLoader.loadL4Sdk === "function") {
    return overrideLoader.loadL4Sdk();
  }
  if (!l4Promise) {
    l4Promise = import("../../lunadb-client.js").catch((err) => {
      l4Promise = null;
      throw err;
    });
  }
  return l4Promise;
}

/**
 * Lazily imports the pure-ESM Edge HTTP/2 SDK (`http-client.js`) from CommonJS.
 * Cached across all Node-RED nodes in the runtime.
 */
async function loadHttpSdk() {
  if (overrideLoader && typeof overrideLoader.loadHttpSdk === "function") {
    return overrideLoader.loadHttpSdk();
  }
  if (!httpPromise) {
    httpPromise = import("../../http-client.js").catch((err) => {
      httpPromise = null;
      throw err;
    });
  }
  return httpPromise;
}

function _setLoaderOverride(loader) {
  overrideLoader = loader || null;
}

function _resetLoaderOverride() {
  overrideLoader = null;
  l4Promise = null;
  httpPromise = null;
}

module.exports = {
  loadL4Sdk,
  loadHttpSdk,
  _setLoaderOverride,
  _resetLoaderOverride,
};
