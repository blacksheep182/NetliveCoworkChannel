// Implements ThirdPartyAgentProvider by bridging SDK callbacks to Java over IPC.

export function createProvider({ ipc, registry, isSerializeBySession = () => false }) {
  let outboundEmitter = null;
  let outboundStale = false;

  const provider = {
    __resetOutbound() {
      outboundEmitter = null;
      outboundStale = false;
    },

    __markOutboundStale() {
      outboundStale = true;
      outboundEmitter = null;
    },

    __outboundEmitter() {
      return outboundStale ? null : outboundEmitter;
    },

    async initialize(context) {
      outboundStale = false;
      outboundEmitter = context?.outbound ?? null;
    },

    async health(input) {
      const res = await ipc.request('provider.health', {
        traceId: input?.traceId ?? '',
      });
      return { online: Boolean(res?.online ?? true) };
    },

    async createSession(input) {
      const res = await ipc.request('provider.createSession', {
        traceId: input?.traceId ?? '',
        ...(input?.title !== undefined ? { title: input.title } : {}),
        ...(input?.extParameters !== undefined ? { extParameters: input.extParameters } : {}),
      });
      if (!res || typeof res.toolSessionId !== 'string' || !res.toolSessionId.trim()) {
        throw Object.assign(new Error('provider.createSession did not return toolSessionId'), {
          code: 'internal_error',
        });
      }
      return {
        toolSessionId: res.toolSessionId.trim(),
        ...(res.title !== undefined ? { title: res.title } : {}),
      };
    },

    async listSlashCommands(input) {
      const res = await ipc.request('provider.listSlashCommands', {
        traceId: input?.traceId ?? '',
        ...(input?.extParameters !== undefined ? { extParameters: input.extParameters } : {}),
      });
      const list = Array.isArray(res?.slashCommands) ? res.slashCommands : [];
      return {
        slashCommands: list
          .filter((item) => item && typeof item.command === 'string' && typeof item.description === 'string')
          .map((item) => ({ command: item.command, description: item.description })),
      };
    },

    async runMessage(input) {
      if (!input || !input.runId || !input.toolSessionId) {
        throw Object.assign(new Error('runMessage requires runId and toolSessionId'), {
          code: 'invalid_input',
        });
      }
      const { stream, providerRun } = registry.create(input.runId, input.toolSessionId, {
        serializeBySession: Boolean(isSerializeBySession()),
      });
      try {
        const res = await ipc.request('provider.runMessage', {
          traceId: input.traceId ?? '',
          runId: input.runId,
          toolSessionId: input.toolSessionId,
          text: input.text ?? '',
          ...(input.extParameters !== undefined ? { extParameters: input.extParameters } : {}),
          ...(input.context !== undefined ? { context: input.context } : {}),
        });
        if (res?.immediateEnd) {
          if (Array.isArray(res.facts) && res.facts.length > 0) {
            stream.push(...res.facts);
          }
          registry.end(
            input.runId,
            res.immediateEnd.outcome ?? 'completed',
            res.immediateEnd.error,
            res.immediateEnd.usage
          );
        }
      } catch (err) {
        registry.cancel(input.runId, input.toolSessionId, 'failed', {
          code: err?.code ?? 'internal_error',
          message: err?.message ?? String(err),
        });
        throw err;
      }
      return providerRun;
    },

    async replyQuestion(input) {
      const result = await ipc.request('provider.replyQuestion', {
        traceId: input?.traceId ?? '',
        questionId: input?.questionId ?? '',
        ...(input?.context !== undefined ? { context: input.context } : {}),
        answers: Array.isArray(input?.answers) ? input.answers : [],
      });
      return { applied: result?.applied === true };
    },

    async replyPermission(input) {
      const result = await ipc.request('provider.replyPermission', {
        traceId: input?.traceId ?? '',
        permissionId: input?.permissionId ?? '',
        ...(input?.context !== undefined ? { context: input.context } : {}),
        reply: input?.reply ?? 'reject',
      });
      return { applied: result?.applied === true };
    },

    async closeSession(input) {
      const toolSessionId = input?.toolSessionId ?? '';
      try {
        await ipc.request('provider.closeSession', { traceId: input?.traceId ?? '', toolSessionId });
      } finally {
        registry.closeSession(toolSessionId);
      }
      return { applied: true };
    },

    async abortSession(input) {
      const runIds = Array.isArray(input?.runIds) ? input.runIds : [];
      try {
        await ipc.request('provider.abortSession', {
          traceId: input?.traceId ?? '',
          toolSessionId: input?.toolSessionId ?? '',
          runIds,
        });
      } finally {
        // Per §5.9: must iterate input.runIds and terminate each active run so facts end
        // and result() resolves to { outcome: 'aborted' }.
        for (const runId of runIds) {
          registry.cancel(runId, input?.toolSessionId ?? '');
        }
      }
      return { applied: true };
    },

    async dispose() {
      outboundStale = true;
      outboundEmitter = null;
      registry.abortAll('Provider disposed');
    },
  };

  return provider;
}
