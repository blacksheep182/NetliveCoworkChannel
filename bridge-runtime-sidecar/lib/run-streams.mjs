// Manages active ProviderRun fact streams and terminal results.
// Guarantees:
// 1. ProviderRun.result() NEVER resolves before the facts AsyncIterable finishes (§5.5).
// 2. Optional per-toolSessionId RunOutputQueue serializes concurrent runs when
//    activeRunChatPolicy === 'forwardToProvider' (§9.2).

export class RunOutputQueue {
  constructor() {
    this.tails = new Map();
  }

  enqueue(toolSessionId, facts) {
    const previous = this.tails.get(toolSessionId) ?? Promise.resolve();
    let release;
    const current = new Promise((resolve) => {
      release = resolve;
    });
    const tail = previous.then(() => current);
    this.tails.set(toolSessionId, tail);
    const self = this;

    return (async function* () {
      await previous;
      try {
        yield* facts;
      } finally {
        release();
        if (self.tails.get(toolSessionId) === tail) {
          self.tails.delete(toolSessionId);
        }
      }
    })();
  }
}

class ManagedRunStream {
  constructor(runId, toolSessionId) {
    this.runId = runId;
    this.toolSessionId = toolSessionId;
    this.buffer = [];
    this.waiters = [];
    this.ended = false;
    this.terminalResult = { outcome: 'completed' };

    this._factsFinishedResolve = null;
    this.factsFinished = new Promise((resolve) => {
      this._factsFinishedResolve = resolve;
    });

    this._terminalResolve = null;
    this.terminalReady = new Promise((resolve) => {
      this._terminalResolve = resolve;
    });
  }

  push(...facts) {
    if (this.ended || facts.length === 0) return;
    for (const fact of facts) {
      if (this.waiters.length > 0) {
        const resolve = this.waiters.shift();
        resolve({ value: fact, done: false });
      } else {
        this.buffer.push(fact);
      }
    }
  }

  end(outcome = 'completed', error = undefined, usage = undefined) {
    if (this.ended) return;
    this.ended = true;
    const result = { outcome };
    if (usage !== undefined) result.usage = usage;
    if (error !== undefined && error !== null) result.error = error;
    this.terminalResult = result;
    this._terminalResolve(result);
    while (this.waiters.length > 0) {
      const resolve = this.waiters.shift();
      resolve({ value: undefined, done: true });
    }
  }

  createFactsIterable(outputQueue = null) {
    const self = this;
    const rawFacts = {
      [Symbol.asyncIterator]() {
        return {
          next() {
            if (self.buffer.length > 0) {
              return Promise.resolve({ value: self.buffer.shift(), done: false });
            }
            if (self.ended) {
              return Promise.resolve({ value: undefined, done: true });
            }
            return new Promise((resolve) => {
              self.waiters.push(resolve);
            });
          },
          return() {
            self.end('aborted');
            return Promise.resolve({ value: undefined, done: true });
          },
        };
      },
    };

    const source = outputQueue ? outputQueue.enqueue(this.toolSessionId, rawFacts) : rawFacts;
    return (async function* () {
      try {
        yield* source;
      } finally {
        self._factsFinishedResolve();
      }
    })();
  }

  async result() {
    const terminal = await this.terminalReady;
    await this.factsFinished;
    return terminal;
  }
}

export class RunStreamRegistry {
  constructor() {
    this.runs = new Map();
    this.outputQueue = new RunOutputQueue();
  }

  create(runId, toolSessionId, { serializeBySession = false } = {}) {
    const stream = new ManagedRunStream(runId, toolSessionId);
    this.runs.set(runId, stream);
    const facts = stream.createFactsIterable(serializeBySession ? this.outputQueue : null);
    const result = async () => {
      try {
        return await stream.result();
      } finally {
        if (this.runs.get(runId) === stream) {
          this.runs.delete(runId);
        }
      }
    };
    return { stream, providerRun: { runId, facts, result } };
  }

  get(runId) {
    return this.runs.get(runId) ?? null;
  }

  end(runId, outcome = 'completed', error = undefined, usage = undefined) {
    const stream = this.runs.get(runId);
    if (!stream) return false;
    stream.end(outcome, error, usage);
    this.runs.delete(runId);
    return true;
  }

  abortAll(reason = 'Runtime disposed') {
    for (const [runId, stream] of this.runs.entries()) {
      stream.end('aborted', { code: 'provider_unavailable', message: reason, retryable: true });
      this.runs.delete(runId);
    }
  }
}
