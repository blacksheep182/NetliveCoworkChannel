// NDJSON bidirectional IPC peer over stdin/stdout (or arbitrary streams for tests).
// Wire format:
//   Request:  { "t": "req", "id": 1, "m": "method.name", "d": { ... } }
//   Response: { "t": "res", "id": 1, "ok": true, "d": { ... } }
//             { "t": "res", "id": 1, "ok": false, "err": { "code": "...", "message": "...", "retryable": false } }
//   Notify:   { "t": "ntf", "m": "event.name", "d": { ... } }

import { createInterface } from 'node:readline';

export class IpcPeer {
  constructor({ input, output, onRequest, onNotify = () => {}, onReadError = () => {}, requestTimeoutMs = 30_000 }) {
    this.input = input;
    this.output = output;
    this.onRequest = onRequest;
    this.onNotify = onNotify;
    this.onReadError = onReadError;
    this.requestTimeoutMs = requestTimeoutMs;
    this.nextId = 1;
    this.pending = new Map();
    this.closed = false;
    this.rl = null;
  }

  run() {
    this.rl = createInterface({ input: this.input, crlfDelay: Infinity });
    this.rl.on('line', (line) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      let msg;
      try {
        msg = JSON.parse(trimmed);
      } catch (err) {
        return;
      }
      this.#dispatch(msg);
    });
    this.rl.on('close', () => {
      this.#rejectAllPending(new Error('IPC stream closed'));
      if (!this.closed) {
        this.closed = true;
        Promise.resolve(this.onReadError(new Error('EOF'))).catch(() => {});
      }
    });
    this.input.on?.('error', (err) => {
      this.#rejectAllPending(err);
      if (!this.closed) {
        this.closed = true;
        Promise.resolve(this.onReadError(err)).catch(() => {});
      }
    });
  }

  request(method, data = {}, timeoutMs = this.requestTimeoutMs) {
    if (this.closed) {
      return Promise.reject(Object.assign(new Error('IPC is closed'), { code: 'provider_unavailable' }));
    }
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = timeoutMs > 0
        ? setTimeout(() => {
            this.pending.delete(id);
            reject(Object.assign(new Error(`IPC request timeout: ${method}`), { code: 'timeout', retryable: true }));
          }, timeoutMs)
        : null;
      timer?.unref?.();
      this.pending.set(id, { resolve, reject, timer });
      this.#write({ t: 'req', id, m: method, d: data });
    });
  }

  notify(method, data = {}) {
    if (this.closed) return;
    this.#write({ t: 'ntf', m: method, d: data });
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.#rejectAllPending(new Error('IPC closed'));
    try {
      this.rl?.close();
    } catch {
      // ignore
    }
  }

  #write(obj) {
    if (this.closed) return;
    try {
      this.output.write(JSON.stringify(obj) + '\n');
    } catch {
      // ignore write failures during shutdown
    }
  }

  #dispatch(msg) {
    if (!msg || typeof msg !== 'object') return;
    if (msg.t === 'req') {
      const id = msg.id;
      Promise.resolve()
        .then(() => this.onRequest(msg.m, msg.d))
        .then(
          (result) => {
            this.#write({ t: 'res', id, ok: true, d: result ?? {} });
          },
          (error) => {
            this.#write({
              t: 'res',
              id,
              ok: false,
              err: {
                code: error?.code ?? 'internal_error',
                message: error?.message ?? String(error),
                ...(typeof error?.retryable === 'boolean' ? { retryable: error.retryable } : {}),
                ...(error?.details && typeof error.details === 'object' ? { details: error.details } : {}),
              },
            });
          }
        );
      return;
    }
    if (msg.t === 'res') {
      const entry = this.pending.get(msg.id);
      if (!entry) return;
      this.pending.delete(msg.id);
      if (entry.timer) clearTimeout(entry.timer);
      if (msg.ok) {
        entry.resolve(msg.d ?? {});
      } else {
        const err = new Error(msg.err?.message ?? 'IPC error');
        err.code = msg.err?.code ?? 'internal_error';
        if (typeof msg.err?.retryable === 'boolean') err.retryable = msg.err.retryable;
        if (msg.err?.details && typeof msg.err.details === 'object') err.details = msg.err.details;
        entry.reject(err);
      }
      return;
    }
    if (msg.t === 'ntf') {
      try {
        this.onNotify(msg.m, msg.d);
      } catch {
        // ignore notification handler errors
      }
    }
  }

  #rejectAllPending(err) {
    for (const [id, entry] of this.pending.entries()) {
      this.pending.delete(id);
      if (entry.timer) clearTimeout(entry.timer);
      entry.reject(err);
    }
  }
}
