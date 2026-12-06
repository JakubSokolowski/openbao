import * as sdk from "./savescum.ts";

const NODES = (
  process.env.OPENBAO_NODES ?? "http://bao1:8200,http://bao2:8200,http://bao3:8200"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const DURABLE_KEYS = ["k0", "k1", "k2", "k3", "k4", "k5"];
const DELETE_KEYS = ["d0", "d1"];
const WORKER_COUNT = 3;

interface HttpResp {
  ok: boolean;
  status: number;
  json: Record<string, unknown> | null;
  text: string;
}

interface KeyModel {
  ackedVersion: number;
  byVersion: Map<number, string>;
  sentVals: Set<string>;
}

const keyModels = new Map<string, KeyModel>();
for (const k of DURABLE_KEYS) {
  keyModels.set(k, { ackedVersion: 0, byVersion: new Map(), sentVals: new Set() });
}

let rootToken = "";
let opCounter = 0;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function req(
  baseUrl: string,
  method: string,
  urlPath: string,
  body?: unknown,
  token?: string,
  timeoutMs = 1500
): Promise<HttpResp> {
  try {
    const headers: Record<string, string> = {};
    if (body !== undefined) headers["content-type"] = "application/json";
    if (token) headers["x-vault-token"] = token;
    const res = await fetch(`${baseUrl}${urlPath}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    let json: Record<string, unknown> | null = null;
    try {
      json = JSON.parse(text) as Record<string, unknown>;
    } catch {
      json = null;
    }
    return { ok: true, status: res.status, json, text };
  } catch {
    return { ok: false, status: 0, json: null, text: "" };
  }
}

function errorText(resp: HttpResp): string {
  if (resp.json && Array.isArray(resp.json.errors)) {
    return resp.json.errors.map(String).join("; ");
  }
  return resp.text.slice(0, 240);
}

function isStorageCorruptionError(status: number, err: string): boolean {
  if (status < 500) return false;
  const lower = err.toLowerCase();
  return (
    lower.includes("corrupt") ||
    lower.includes("checksum") ||
    lower.includes("freelist") ||
    lower.includes("invalid page") ||
    lower.includes("panic") ||
    lower.includes("decryption failed") ||
    lower.includes("cipher: message authentication failed") ||
    lower.includes("failed to decrypt")
  );
}

async function waitForNodeHttp(baseUrl: string): Promise<void> {
  for (let i = 0; i < 200; i++) {
    const res = await req(
      baseUrl,
      "GET",
      "/v1/sys/health?standbyok=true&uninitcode=200&sealedcode=200",
      undefined,
      undefined,
      1000
    );
    if (res.ok && res.status === 200) return;
    await sleep(100);
  }
  throw new Error(`timed out waiting for HTTP on ${baseUrl}`);
}

async function bootstrapCluster(): Promise<void> {
  for (const node of NODES) {
    await waitForNodeHttp(node);
  }

  // Initialize bao1 (static auto-seal uses recovery_shares/recovery_threshold)
  const primary = NODES[0];
  let initOk = false;
  for (let i = 0; i < 60; i++) {
    const initResp = await req(
      primary,
      "PUT",
      "/v1/sys/init",
      { recovery_shares: 1, recovery_threshold: 1 },
      undefined,
      3000
    );
    if (initResp.ok && initResp.status === 200 && initResp.json?.root_token) {
      rootToken = String(initResp.json.root_token);
      initOk = true;
      break;
    }
    await sleep(150);
  }
  if (!initOk || !rootToken) {
    throw new Error("failed to initialize OpenBao primary node");
  }

  // Wait for primary to become active
  let activeOk = false;
  for (let i = 0; i < 100; i++) {
    const h = await req(primary, "GET", "/v1/sys/health", undefined, undefined, 1000);
    if (h.ok && h.status === 200) {
      activeOk = true;
      break;
    }
    await sleep(100);
  }
  if (!activeOk) {
    throw new Error("timed out waiting for bao1 to become active leader");
  }

  // Ensure followers join the Raft cluster and unseal
  for (const follower of NODES.slice(1)) {
    for (let i = 0; i < 30; i++) {
      const h = await req(
        follower,
        "GET",
        "/v1/sys/health?standbyok=true",
        undefined,
        undefined,
        1000
      );
      if (h.ok && (h.status === 200 || h.status === 429)) break;
      await req(
        follower,
        "POST",
        "/v1/sys/storage/raft/join",
        { leader_api_addr: primary },
        undefined,
        1500
      );
      await sleep(150);
    }
  }

  // Wait for all 3 nodes to appear as Raft voters
  let votersReady = false;
  for (let i = 0; i < 100; i++) {
    const cfg = await req(
      primary,
      "GET",
      "/v1/sys/storage/raft/configuration",
      undefined,
      rootToken,
      1500
    );
    const servers = (
      cfg.json?.data as { config?: { servers?: Array<{ node_id?: string; voter?: boolean }> } }
    )?.config?.servers;
    if (Array.isArray(servers) && servers.filter((s) => s.voter).length >= NODES.length) {
      votersReady = true;
      break;
    }
    await sleep(150);
  }
  if (!votersReady) {
    throw new Error("timed out waiting for all 3 OpenBao Raft voters");
  }

  // Enable KV v2 secrets engine at secret/
  for (let i = 0; i < 20; i++) {
    const mount = await req(
      primary,
      "POST",
      "/v1/sys/mounts/secret",
      { type: "kv", options: { version: "2" } },
      rootToken,
      2000
    );
    if (mount.ok && (mount.status === 200 || mount.status === 204)) break;
    if (mount.ok && mount.status === 400 && errorText(mount).includes("path is already in use")) {
      break;
    }
    await sleep(150);
  }

  // Seed durable keys with version 1
  for (const key of DURABLE_KEYS) {
    const model = keyModels.get(key)!;
    const val = `seed-${key}-v1`;
    model.sentVals.add(val);
    let seeded = false;
    for (let i = 0; i < 20; i++) {
      const resp = await req(
        primary,
        "POST",
        `/v1/secret/data/${key}`,
        { data: { val } },
        rootToken,
        2000
      );
      const ver = (resp.json?.data as { version?: number } | undefined)?.version;
      if (resp.ok && resp.status === 200 && typeof ver === "number" && ver >= 1) {
        model.ackedVersion = ver;
        model.byVersion.set(ver, val);
        seeded = true;
        break;
      }
      await sleep(150);
    }
    if (!seeded) {
      throw new Error(`failed to seed initial key ${key}`);
    }
  }
}

async function writeDurableKey(node: string, key: string, useCas: boolean): Promise<void> {
  const model = keyModels.get(key)!;
  const seq = ++opCounter;
  const val = `op-${seq}-${key}`;
  model.sentVals.add(val);
  const ackedBeforeSend = model.ackedVersion;
  const expectedCas = ackedBeforeSend;

  const body = useCas
    ? { options: { cas: expectedCas }, data: { val, seq } }
    : { data: { val, seq } };

  const resp = await req(node, "POST", `/v1/secret/data/${key}`, body, rootToken, 1500);
  if (!resp.ok) return;

  const err = errorText(resp);
  sdk.always("no_storage_corruption_500", !isStorageCorruptionError(resp.status, err), {
    op: useCas ? "cas_write" : "write",
    node,
    key,
    status: resp.status,
    err,
  });

  if (resp.status === 400 && useCas) {
    sdk.sometimes("kv_cas_conflict", true);
    return;
  }

  if (resp.status === 200) {
    const returnedVer = (resp.json?.data as { version?: number } | undefined)?.version;
    sdk.always("kv_write_returns_version", typeof returnedVer === "number" && returnedVer >= 1, {
      node,
      key,
      returnedVer,
    });
    if (typeof returnedVer !== "number") return;

    if (useCas) {
      sdk.always("kv_cas_exact_version", returnedVer === expectedCas + 1, {
        node,
        key,
        expectedCas,
        returnedVer,
      });
    }

    // A newly committed Raft write must strictly advance past every previously acknowledged version
    sdk.always("kv_write_monotonic_version", returnedVer > ackedBeforeSend, {
      node,
      key,
      prevAcked: ackedBeforeSend,
      returnedVer,
      val,
    });

    const existing = model.byVersion.get(returnedVer);
    sdk.always("kv_version_unique_payload", existing === undefined || existing === val, {
      node,
      key,
      version: returnedVer,
      existing,
      val,
    });

    model.byVersion.set(returnedVer, val);
    if (returnedVer > ackedBeforeSend) {
      model.ackedVersion = returnedVer;
    }
    sdk.sometimes("kv_write_ok", true);
    sdk.maximize("max_kv_version", returnedVer);
  }
}

async function readDurableKey(node: string, key: string): Promise<void> {
  const model = keyModels.get(key)!;
  const resp = await req(node, "GET", `/v1/secret/data/${key}`, undefined, rootToken, 1500);
  if (!resp.ok) return;

  const err = errorText(resp);
  sdk.always("no_storage_corruption_500", !isStorageCorruptionError(resp.status, err), {
    op: "read",
    node,
    key,
    status: resp.status,
    err,
  });

  if (resp.status === 404 && model.ackedVersion > 0) {
    sdk.always("kv_durable_key_never_404", false, {
      node,
      key,
      ackedVersion: model.ackedVersion,
    });
    return;
  }

  if (resp.status === 200) {
    const outer = resp.json?.data as
      | { data?: { val?: string }; metadata?: { version?: number; destroyed?: boolean } }
      | undefined;
    const readVer = outer?.metadata?.version;
    const readVal = outer?.data?.val;

    sdk.always("kv_read_has_valid_payload", typeof readVer === "number" && typeof readVal === "string", {
      node,
      key,
      readVer,
      readVal,
    });
    if (typeof readVer !== "number" || typeof readVal !== "string") return;

    sdk.always("kv_read_known_value", model.sentVals.has(readVal), {
      node,
      key,
      readVer,
      readVal,
    });

    const knownAtVer = model.byVersion.get(readVer);
    sdk.always("kv_read_matches_version_history", knownAtVer === undefined || knownAtVer === readVal, {
      node,
      key,
      readVer,
      knownAtVer,
      readVal,
    });

    sdk.sometimes("kv_read_ok", true);
    if (readVer >= model.ackedVersion) {
      sdk.sometimes("kv_read_caught_up", true);
    }
  }
}

async function exerciseDeleteKey(node: string, key: string): Promise<void> {
  const seq = ++opCounter;
  const val = `del-${seq}-${key}`;
  const w = await req(node, "POST", `/v1/secret/data/${key}`, { data: { val } }, rootToken, 1500);
  if (w.ok) {
    const err = errorText(w);
    sdk.always("no_storage_corruption_500", !isStorageCorruptionError(w.status, err), {
      op: "delete_seed",
      node,
      key,
      status: w.status,
      err,
    });
  }
  const d = await req(node, "DELETE", `/v1/secret/data/${key}`, undefined, rootToken, 1500);
  if (d.ok && (d.status === 200 || d.status === 204)) {
    sdk.sometimes("kv_delete_ok", true);
  }
}

async function listKeys(node: string): Promise<void> {
  const resp = await req(node, "GET", "/v1/secret/metadata?list=true", undefined, rootToken, 1500);
  if (!resp.ok) return;
  const err = errorText(resp);
  sdk.always("no_storage_corruption_500", !isStorageCorruptionError(resp.status, err), {
    op: "list",
    node,
    status: resp.status,
    err,
  });
  if (resp.status === 200) {
    const keys = (resp.json?.data as { keys?: string[] } | undefined)?.keys;
    if (Array.isArray(keys)) {
      sdk.sometimes("kv_list_ok", true);
      sdk.always(
        "kv_list_contains_durable_keys",
        DURABLE_KEYS.every((k) => keys.includes(k)),
        { node, keys }
      );
    }
  }
}

async function checkRaftConfig(node: string): Promise<void> {
  const resp = await req(
    node,
    "GET",
    "/v1/sys/storage/raft/configuration",
    undefined,
    rootToken,
    1500
  );
  if (!resp.ok || resp.status !== 200) return;
  const servers = (
    resp.json?.data as { config?: { servers?: Array<{ node_id?: string; voter?: boolean; leader?: boolean }> } }
  )?.config?.servers;
  if (Array.isArray(servers)) {
    const voters = servers.filter((s) => s.voter).length;
    const leaders = servers.filter((s) => s.leader).length;
    sdk.always("raft_config_at_most_one_leader", leaders <= 1, { node, servers });
    if (voters === NODES.length && leaders === 1) {
      sdk.sometimes("raft_all_three_voters", true);
    }
  }
}

async function triggerStepDown(node: string): Promise<void> {
  const resp = await req(node, "POST", "/v1/sys/step-down", undefined, rootToken, 1500);
  if (resp.ok && (resp.status === 200 || resp.status === 204)) {
    sdk.sometimes("leader_step_down_ok", true);
  }
}

async function workerLoop(
  workerId: number,
  features: Record<string, boolean>
): Promise<void> {
  while (true) {
    const node = sdk.drawChoice(NODES);
    const key = sdk.drawChoice(DURABLE_KEYS);
    const roll = sdk.drawInt(0, 99);

    if (roll < 35) {
      await readDurableKey(node, key);
    } else if (roll < 65 && features.cas_writes) {
      await writeDurableKey(node, key, true);
    } else if (roll < 80 && features.unconditional_writes) {
      await writeDurableKey(node, key, false);
    } else if (roll < 88 && features.list_keys) {
      await listKeys(node);
    } else if (roll < 94 && features.deletes) {
      await exerciseDeleteKey(node, sdk.drawChoice(DELETE_KEYS));
    } else if (roll < 98 && features.raft_config) {
      await checkRaftConfig(node);
    } else if (features.step_down && workerId === 0) {
      await triggerStepDown(node);
    } else {
      await writeDurableKey(node, key, true);
    }

    await sleep(sdk.drawInt(20, 90));
  }
}

async function main(): Promise<void> {
  await bootstrapCluster();
  sdk.setupComplete();

  const features = sdk.swarmFeatures([
    "cas_writes",
    "unconditional_writes",
    "deletes",
    "list_keys",
    "raft_config",
    "step_down",
  ]);

  const workers: Promise<void>[] = [];
  for (let i = 0; i < WORKER_COUNT; i++) {
    workers.push(workerLoop(i, features));
  }
  await Promise.all(workers);
}

main().catch((err) => {
  console.error("openbao driver fatal:", err);
  process.exit(1);
});
