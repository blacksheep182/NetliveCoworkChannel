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
    void tail.then(() => {
      if (this.tails.get(toolSessionId) === tail) {
        this.tails.delete(toolSessionId);
      }
    });

    return {
      facts: (async function* () {
        await previous;
        yield* facts;
      })(),
      release,
    };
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
    this.factsIterator = null;
    this.releaseOutput = null;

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
    if (this.buffer.length === 0) this.closeFacts();
  }

  cancel(outcome, error) {
    this.buffer.length = 0;
    if (this.ended) this.closeFacts();
    else this.end(outcome, error);
  }

  closeFacts() {
    // An iterator returned to the SDK may have been cancelled before its first next().
    void this.factsIterator.return().then(() => this.finishFacts(), () => this.finishFacts());
  }

  finishFacts() {
    this.releaseOutput?.();
    this._factsFinishedResolve();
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

    const queued = outputQueue?.enqueue(this.toolSessionId, rawFacts);
    this.releaseOutput = queued?.release;
    const source = queued?.facts ?? rawFacts;
    this.factsIterator = (async function* () {
      try {
        yield* source;
      } finally {
        self.finishFacts();
      }
    })();
    return this.factsIterator;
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
    if (this.runs.has(runId)) {
      throw Object.assign(new Error('run is already active: ' + runId), { code: 'invalid_input' });
    }
    const stream = new ManagedRunStream(runId, toolSessionId);
    this.runs.set(runId, stream);
    const facts = stream.createFactsIterable(serializeBySession ? this.outputQueue : null);
    const terminal = stream.result();
    void terminal.then(() => {
      if (this.runs.get(runId) === stream) {
        this.runs.delete(runId);
      }
    });
    return { stream, providerRun: { runId, facts, result: () => terminal } };
  }

  get(runId) {
    const stream = this.runs.get(runId);
    return stream && !stream.ended ? stream : null;
  }

  end(runId, outcome = 'completed', error = undefined, usage = undefined) {
    const stream = this.get(runId);
    if (!stream) return false;
    stream.end(outcome, error, usage);
    return true;
  }

  cancel(runId, toolSessionId, outcome = 'aborted', error = undefined) {
    const stream = this.runs.get(runId);
    if (stream?.toolSessionId === toolSessionId) stream.cancel(outcome, error);
  }

  closeSession(toolSessionId) {
    for (const stream of this.runs.values()) {
      if (stream.toolSessionId === toolSessionId) stream.cancel('aborted');
    }
  }

  abortAll(reason = 'Runtime disposed') {
    for (const stream of this.runs.values()) {
      stream.cancel('aborted', { code: 'provider_unavailable', message: reason, retryable: true });
    }
  }
}
