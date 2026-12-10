import { createSidecarCore } from '../lib/sidecar-core.mjs';

const groupId = 'room-fixture';
const extParameters = { platformExtParam: {
  businessSessionDomain: 'im', businessSessionType: 'group', businessSessionId: groupId,
} };

async function sendMessages(provider) {
  await core.ipc.request('fixture.ready');
  const { toolSessionId } = await provider.createSession({ extParameters });
  for (const account of ['alice', 'bob', 'charlie']) {
    const run = await provider.runMessage({
      runId: 'run-' + account, toolSessionId, text: '你好，🙂',
      context: { sendUserAccount: account, assistantAccount: 'bot-account' },
      extParameters: { ...extParameters, businessExtParam: {
        imGroupId: groupId, businessMessageId: 'message-' + account, atList: ['bot-account'],
      } },
    });
    void (async () => {
      for await (const fact of run.facts) {
        if (fact.type === 'text.done') core.ipc.notify('fixture.reply', { account, fact });
      }
    })();
  }
  core.ipc.notify('fixture.messagesSent', {});
}

const sdk = {
  async createBridgeRuntime({ provider }) {
    return {
      async start() {
        await provider.initialize();
        setImmediate(() => void sendMessages(provider).catch((error) => {
          core.ipc.notify('fixture.failure', { message: String(error) });
        }));
      },
      async stop() { await provider.dispose(); },
      getStatus() { return { state: 'ready' }; },
    };
  },
};

const core = createSidecarCore({ input: process.stdin, output: process.stdout, sdk });
