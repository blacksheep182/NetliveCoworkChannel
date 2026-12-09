// sidecar 核心：组装 IPC、provider 宿主与 runtime 请求处理。
// Java→sidecar 请求：runtime.start/stop/status/diagnostics、run.push、outbound.emit、auth.qrcode.run/cancel。
// sidecar→Java 通知：runtime.state（状态轮询变化）、auth.qrcode.snapshot、log。
// CLI（sidecar.mjs）与 selftest（test/sidecar.test.mjs）共用本模块。

import { RunStreamRegistry } from './run-streams.mjs';
import { createProvider } from './provider-host.mjs';
import { IpcPeer } from './ipc.mjs';

const STATUS_POLL_INTERVAL_MS = 500;

export function createSidecarCore({ input, output, sdk = null, loadSdk = null, onShutdown = null } = {}) {
  const state = {
    sdk: sdk ?? null,
    provider: null,
    registry: new RunStreamRegistry(),
    ipc: null,
    runtime: null,
    pollTimer: null,
    lastNotifiedStatus: null,
    stopping: false,
    startPromise: null,
    serializeBySession: false,
    activeAuthCancels: new Map(),
  };

  async function resolveSdk() {
    if (!state.sdk) {
      state.sdk = sdk ?? (await (loadSdk ? loadSdk() : import('@wecode/bridge-runtime-sdk')));
    }
    return state.sdk;
  }

  function log(level, msg) {
    try {
      state.ipc?.notify('log', { level, msg: typeof msg === 'string' ? msg : safeStringify(msg) });
    } catch {
      // 日志转发失败不致命
    }
  }

  function safeStringify(value) {
    try {
      return typeof value === 'object' && value !== null ? JSON.stringify(value) : String(value);
    } catch {
      return String(value);
    }
  }

  // ------------------------------------------------------------ Java→sidecar 请求

  async function handleRequest(method, d) {
    switch (method) {
      case 'runtime.start':
        return runtimeStart(d);
      case 'runtime.stop':
        return runtimeStop();
      case 'runtime.status':
        return runtimeStatus();
      case 'runtime.diagnostics':
        return runtimeDiagnostics();
      case 'run.push':
        return runPush(d);
      case 'outbound.emit':
        return outboundEmit(d);
      case 'auth.qrcode.run':
        return qrcodeAuthRun(d);
      case 'auth.qrcode.cancel':
        return qrcodeAuthCancel(d);
      default:
        throw Object.assign(new Error('unknown method: ' + method), { code: 'method_not_found' });
    }
  }

  async function runtimeStart(d) {
    if (!d || typeof d !== 'object') throw new Error('runtime.start requires payload');
    if (!d.ak || !d.sk) throw new Error('runtime.start requires ak/sk');
    if (!d.channel) throw new Error('runtime.start requires channel');
    if (state.runtime) {
      const currentState = state.runtime.getStatus?.()?.state;
      if (currentState === 'failed' || currentState === 'idle') {
        await runtimeStop();
      } else {
        throw Object.assign(new Error('runtime already started'), { code: 'already_started' });
      }
    }
    if (state.stopping) throw Object.assign(new Error('sidecar is stopping'), { code: 'stopping' });
    // 并发去重：宿主（activate/connect/onSpawned）可能同时触发 runtime.start，
    // 若不做在飞合并，会创建多个 runtime、开多条网关连接并互相挤占（duplicate_connection）。
    if (!state.startPromise) {
      state.startPromise = doRuntimeStart(d).finally(() => {
        state.startPromise = null;
      });
    }
    return state.startPromise;
  }

  async function doRuntimeStart(d) {
    const sdk = await resolveSdk();
    state.serializeBySession = d.requestRunPolicy === 'forwardToProvider';
    state.provider.__resetOutbound();
    const env = d.env === 'uat' || d.env === 'prod' ? d.env : undefined;
    const runtime = await sdk.createBridgeRuntime({
      provider: state.provider,
      gatewayHost: {
        ...(env ? { env } : {}),
        ...(d.gatewayUrl ? { url: d.gatewayUrl } : {}),
        auth: { ak: d.ak, sk: d.sk },
        register: {
          channel: d.channel,
          toolVersion: d.toolVersion ?? '1.0.0',
          ...(d.pluginVersion ? { pluginVersion: d.pluginVersion } : {}),
        },
      },
      ...(d.requestRunPolicy ? { requestRunPolicy: { activeRunChatPolicy: d.requestRunPolicy } } : {}),
      logger: {
        debug: (m, meta) => log('debug', meta !== undefined ? `${m} ${safeStringify(meta)}` : m),
        info: (m, meta) => log('info', meta !== undefined ? `${m} ${safeStringify(meta)}` : m),
        warn: (m, meta) => log('warn', meta !== undefined ? `${m} ${safeStringify(meta)}` : m),
        error: (m, meta) => log('error', meta !== undefined ? `${m} ${safeStringify(meta)}` : m),
      },
    });
    state.runtime = runtime;
    try {
      await runtime.start();
    } catch (error) {
      state.runtime = null;
      throw Object.assign(new Error('runtime start failed: ' + (error?.message ?? String(error))), {
        code: error?.code ?? 'runtime_start_failed',
      });
    }
    startStatusPolling();
    return {};
  }

  async function runtimeStop() {
    // 若 start 尚在飞，先等它落定再判断/停机，避免漏停刚创建的 runtime。
    if (state.startPromise) {
      await state.startPromise.catch(() => {});
    }
    if (!state.runtime) return {};
    stopStatusPolling();
    try {
      await state.runtime.stop();
    } finally {
      // 停机后旧 outbound emitter 禁用（§4.3）
      state.provider.__markOutboundStale();
      state.registry.abortAll('Runtime stopped');
      state.runtime = null;
    }
    return {};
  }

  function runtimeStatus() {
    const status = state.runtime?.getStatus?.();
    return status ? normalizeStatus(status) : { state: 'idle' };
  }

  async function runtimeDiagnostics() {
    const diagnostics = state.runtime?.getDiagnostics?.();
    if (diagnostics && typeof diagnostics.then === 'function') {
      return await diagnostics;
    }
    return diagnostics ?? {};
  }

  function runPush(d) {
    if (!d || typeof d !== 'object' || !d.runId) throw new Error('run.push requires runId');
    const stream = state.registry.get(d.runId);
    if (!stream) {
      // 已收口（abort 竞态等）：Java 容忍该错误并按已结束处理
      throw Object.assign(new Error('run not found or already ended: ' + d.runId), {
        code: 'run_not_found',
      });
    }
    const facts = Array.isArray(d.facts) ? d.facts : [];
    if (facts.length > 0) stream.push(...facts);
    if (d.end) {
      stream.end(d.end.outcome ?? 'completed', d.end.error, d.end.usage);
      state.registry.end(stream.runId, d.end.outcome ?? 'completed', d.end.error, d.end.usage);
    }
    return { ackedSeq: d.seq };
  }

  async function outboundEmit(d) {
    if (!d || typeof d !== 'object' || !d.toolSessionId || !d.runId) {
      throw new Error('outbound.emit requires toolSessionId/runId');
    }
    const emitter = state.provider.__outboundEmitter();
    if (!emitter || typeof emitter.emitOutboundRun !== 'function') {
      throw Object.assign(new Error('outbound emitter unavailable (runtime not started or stopped)'), {
        code: 'outbound_unavailable',
      });
    }
    const facts = Array.isArray(d.facts) ? d.facts : [];
    await emitter.emitOutboundRun({
      toolSessionId: d.toolSessionId,
      runId: d.runId,
      trigger: d.trigger ?? 'system',
      facts: toIterable(facts),
      ...(d.businessPush ? { businessPush: d.businessPush } : {}),
    });
    return {};
  }

  async function qrcodeAuthRun(d) {
    const sdk = await resolveSdk();
    const authRef = d?.authRef ?? '';
    const cancelToken = { cancelled: false };
    if (authRef) state.activeAuthCancels.set(authRef, cancelToken);
    const onSnapshot = (snapshot) => {
      if (cancelToken.cancelled) return;
      state.ipc.notify('auth.qrcode.snapshot', {
        ...(authRef ? { authRef } : {}),
        ...(snapshot ?? {}),
      });
    };
    try {
      const policy = {
        refreshOnExpired: d?.refreshOnExpired !== false,
        maxRefreshCount: d?.maxRefreshCount ?? 3,
        ...(typeof d?.pollIntervalMs === 'number' && d.pollIntervalMs > 0
          ? { pollIntervalMs: d.pollIntervalMs }
          : {}),
      };
      const final = await sdk.qrcodeAuth.run({
        environment: d?.environment ?? 'prod',
        channel: d?.channel ?? 'NetLIVE Cowork',
        mac: d?.mac ?? 'netlivecowork-cloud',
        policy,
        onSnapshot,
      });
      return final ?? {};
    } finally {
      if (authRef && state.activeAuthCancels.get(authRef) === cancelToken) {
        state.activeAuthCancels.delete(authRef);
      }
    }
  }

  function qrcodeAuthCancel(d) {
    const authRef = d?.authRef ?? '';
    if (authRef && state.activeAuthCancels.has(authRef)) {
      state.activeAuthCancels.get(authRef).cancelled = true;
      state.activeAuthCancels.delete(authRef);
    }
    return { cancelled: true };
  }

  function toIterable(items) {
    return (async function* emit() {
      yield* items;
    })();
  }

  // ------------------------------------------------------------ 状态轮询 → runtime.state

  function normalizeStatus(status) {
    const out = { state: status.state ?? 'idle' };
    if (status.failureReason !== undefined && status.failureReason !== null) {
      out.failureReason = status.failureReason;
    }
    const code = status.error?.code ?? status.error?.message;
    if (code) out.code = code;
    return out;
  }

  function startStatusPolling() {
    stopStatusPolling();
    state.lastNotifiedStatus = null;
    state.pollTimer = setInterval(() => {
      try {
        const status = state.runtime?.getStatus?.();
        if (!status) return;
        const normalized = normalizeStatus(status);
        const prev = state.lastNotifiedStatus;
        const changed =
          !prev ||
          prev.state !== normalized.state ||
          prev.failureReason !== normalized.failureReason;
        if (changed) {
          state.lastNotifiedStatus = normalized;
          state.ipc.notify('runtime.state', normalized);
        }
      } catch {
        // 单次查询失败不打断轮询
      }
    }, STATUS_POLL_INTERVAL_MS);
    state.pollTimer.unref?.();
  }

  function stopStatusPolling() {
    if (state.pollTimer) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
    }
  }

  // ------------------------------------------------------------ 生命周期

  async function shutdown() {
    if (state.stopping) return;
    state.stopping = true;
    stopStatusPolling();
    for (const token of state.activeAuthCancels.values()) {
      token.cancelled = true;
    }
    state.activeAuthCancels.clear();
    try {
      await runtimeStop();
    } catch {
      // 停机失败也继续退出
    }
    state.ipc.close();
    if (onShutdown) onShutdown();
  }

  // 组装顺序：先建 IPC（handler 闭包引用 state），再建 provider（引用 ipc）。
  const ipc = new IpcPeer({
    input,
    output,
    onRequest: (method, d) => handleRequest(method, d),
    onNotify: () => {},
    onReadError: async () => {
      await shutdown();
    },
  });
  state.ipc = ipc;
  state.provider = createProvider({
    ipc,
    registry: state.registry,
    isSerializeBySession: () => state.serializeBySession,
  });
  ipc.run();

  return { ipc, state, shutdown };
}
