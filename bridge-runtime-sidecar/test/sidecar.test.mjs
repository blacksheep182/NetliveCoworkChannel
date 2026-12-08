import test from 'node:test';
import assert from 'node:assert/strict';
import { PassThrough } from 'node:stream';
import { createSidecarCore } from '../lib/sidecar-core.mjs';
import { IpcPeer } from '../lib/ipc.mjs';

function createFakeSdk() {
  let activeProvider = null;
  let startedCount = 0;
  let stoppedCount = 0;
  let lastOptions = null;
  const outboundRuns = [];

  const sdk = {
    async createBridgeRuntime(options) {
      lastOptions = options;
      activeProvider = options.provider;
      let status = { state: 'idle', failureReason: null };
      return {
        async start() {
          startedCount++;
          status = { state: 'starting', failureReason: null };
          await new Promise((r) => setTimeout(r, 20));
          await activeProvider.initialize?.({
            outbound: {
              async emitOutboundMessage() {
                return { applied: true };
              },
              async emitOutboundRun(input) {
                const collected = [];
                for await (const f of input.facts) {
                  collected.push(f);
                }
                outboundRuns.push({
                  toolSessionId: input.toolSessionId,
                  runId: input.runId,
                  trigger: input.trigger,
                  businessPush: input.businessPush,
                  facts: collected,
                });
                return { applied: true };
              },
            },
          });
          status = { state: 'ready', failureReason: null };
        },
        async stop() {
          stoppedCount++;
          status = { state: 'stopping', failureReason: null };
          await activeProvider.dispose?.();
          status = { state: 'idle', failureReason: null };
        },
        getStatus() {
          return status;
        },
        getDiagnostics() {
          return { gatewayState: status.state, failures: [] };
        },
      };
    },
    qrcodeAuth: {
      async run({ environment, channel, mac, onSnapshot }) {
        assert.equal(environment, 'uat');
        assert.equal(channel, 'netlivecowork');
        assert.ok(mac);
        onSnapshot({
          type: 'qrcode_generated',
          qrcode: 'qr-token-1',
          display: { qrcode: 'https://welink/qr/1', weUrl: 'we://qr/1', pcUrl: 'https://pc/qr/1' },
          expiresAt: '2026-12-08T18:00:00Z',
        });
        onSnapshot({ type: 'scanned', qrcode: 'qr-token-1' });
        onSnapshot({
          type: 'confirmed',
          credentials: { ak: 'ak-test', sk: 'sk-test' },
          assistantInfo: { name: 'CoWork助手', nameEn: 'CoWork', desc: 'desc', descEn: 'desc' },
        });
      },
    },
    _inspect() {
      return { activeProvider, startedCount, stoppedCount, lastOptions, outboundRuns };
    },
  };
  return sdk;
}

function createHarness(sdk, onJavaRequest) {
  const javaToSidecar = new PassThrough();
  const sidecarToJava = new PassThrough();
  const notifications = [];

  const core = createSidecarCore({
    input: javaToSidecar,
    output: sidecarToJava,
    sdk,
  });

  const javaPeer = new IpcPeer({
    input: sidecarToJava,
    output: javaToSidecar,
    onRequest: onJavaRequest,
    onNotify: (m, d) => notifications.push({ m, d }),
  });
  javaPeer.run();

  return {
    core,
    javaPeer,
    notifications,
    async close() {
      await core.shutdown();
      javaPeer.close();
    },
  };
}

test('runtime.start deduplicates concurrent starts, passes env, and handles group chat + outbound', async () => {
  const sdk = createFakeSdk();
  const receivedCalls = [];

  const h = createHarness(sdk, async (method, data) => {
    receivedCalls.push({ method, data });
    if (method === 'provider.createSession') {
      return { toolSessionId: 'ses_group_1', title: 'Group Chat' };
    }
    if (method === 'provider.runMessage') {
      // Asynchronously push facts and end run
      setTimeout(() => {
        h.javaPeer.request('run.push', {
          runId: data.runId,
          seq: 1,
          facts: [
            { type: 'message.start', messageId: 'msg_1' },
            {
              type: 'text.done',
              messageId: 'msg_1',
              partId: 'prt_1',
              content: 'Hello group!',
              extParameters: {
                businessExtParam: {
                  quoteMessageId: data.extParameters?.businessExtParam?.businessMessageId,
                  atList: [data.context?.sendUserAccount],
                },
              },
            },
            { type: 'message.done', messageId: 'msg_1' },
          ],
          end: { outcome: 'completed' },
        });
      }, 10);
      return {};
    }
    if (method === 'provider.abortSession') {
      return { applied: true };
    }
    return { applied: true };
  });

  try {
    // Concurrent start deduplication
    await Promise.all([
      h.javaPeer.request('runtime.start', {
        env: 'prod',
        ak: 'ak-1',
        sk: 'sk-1',
        channel: 'netlivecowork',
        requestRunPolicy: 'forwardToProvider',
      }),
      h.javaPeer.request('runtime.start', {
        env: 'prod',
        ak: 'ak-1',
        sk: 'sk-1',
        channel: 'netlivecowork',
        requestRunPolicy: 'forwardToProvider',
      }),
    ]);

    const info = sdk._inspect();
    assert.equal(info.startedCount, 1);
    assert.equal(info.lastOptions.gatewayHost.env, 'prod');
    assert.equal(info.lastOptions.requestRunPolicy.activeRunChatPolicy, 'forwardToProvider');
    const sender = { sendUserAccount: 'reviewer' };
    await info.activeProvider.replyQuestion({ questionId: 'q1', answers: [], context: sender });
    await info.activeProvider.replyPermission({ permissionId: 'p1', reply: 'once', context: sender });
    for (const method of ['provider.replyQuestion', 'provider.replyPermission'])
      assert.deepEqual(receivedCalls.find(call => call.method === method).data.context, sender);

    // Group chat createSession + runMessage with chatHistory & atList
    const session = await info.activeProvider.createSession({
      traceId: 't1',
      extParameters: {
        platformExtParam: {
          businessSessionDomain: 'im',
          businessSessionType: 'group',
          businessSessionId: 'grp-100',
        },
      },
    });
    assert.equal(session.toolSessionId, 'ses_group_1');

    const run = await info.activeProvider.runMessage({
      traceId: 't2',
      runId: 'run-grp-1',
      toolSessionId: 'ses_group_1',
      text: '@assistant summarize',
      context: { assistantAccount: 'pa_1', sendUserAccount: 'u001', suppressReply: false },
      extParameters: {
        platformExtParam: {
          businessSessionDomain: 'im',
          businessSessionType: 'group',
          businessSessionId: 'grp-100',
        },
        businessExtParam: {
          imGroupId: 'grp-100',
          businessMessageId: 'bm-42',
          atList: ['pa_1'],
          chatHistory: [
            { senderAccount: 'u002', senderName: 'Alice', content: 'Build failed', timestamp: 1700000000000, chatContentType: 'TEXT_MSG' },
          ],
        },
      },
    });

    const facts = [];
    for await (const f of run.facts) {
      facts.push(f);
    }
    const terminal = await run.result();
    assert.equal(terminal.outcome, 'completed');
    assert.equal(facts.length, 3);
    assert.equal(facts[1].extParameters.businessExtParam.quoteMessageId, 'bm-42');
    assert.deepEqual(facts[1].extParameters.businessExtParam.atList, ['u001']);

    // Outbound proactive group push via emitOutboundRun
    await h.javaPeer.request('outbound.emit', {
      toolSessionId: 'ses_group_1',
      runId: 'run-out-1',
      trigger: 'scheduled',
      businessPush: {
        businessSessionDomain: 'im',
        businessType: 'group',
        businessId: 'grp-100',
      },
      facts: [
        { type: 'message.start', messageId: 'msg_out_1' },
        { type: 'text.done', messageId: 'msg_out_1', partId: 'prt_out_1', content: 'Task finished' },
        { type: 'message.done', messageId: 'msg_out_1' },
      ],
    });
    assert.equal(info.outboundRuns.length, 1);
    assert.equal(info.outboundRuns[0].businessPush.businessType, 'group');
    assert.equal(info.outboundRuns[0].businessPush.businessId, 'grp-100');

    // QR auth flow
    await h.javaPeer.request('auth.qrcode.run', {
      authRef: 'auth-1',
      environment: 'uat',
      channel: 'netlivecowork',
      mac: 'mac-1',
    });
    const snapshots = h.notifications.filter((n) => n.m === 'auth.qrcode.snapshot');
    assert.equal(snapshots.length, 3);
    assert.equal(snapshots[0].d.type, 'qrcode_generated');
    assert.equal(snapshots[2].d.type, 'confirmed');
    assert.equal(snapshots[2].d.credentials.ak, 'ak-test');
  } finally {
    await h.close();
  }
});

test('abortSession terminates all active runs and resolves result to aborted', async () => {
  const sdk = createFakeSdk();
  const h = createHarness(sdk, async () => ({}));
  try {
    await h.javaPeer.request('runtime.start', {
      env: 'uat',
      ak: 'ak-2',
      sk: 'sk-2',
      channel: 'netlivecowork',
    });
    const provider = sdk._inspect().activeProvider;
    const run = await provider.runMessage({
      traceId: 't-abort',
      runId: 'run-abort-1',
      toolSessionId: 'ses_1',
      text: 'long task',
    });
    const abortRes = await provider.abortSession({
      traceId: 't-abort-2',
      toolSessionId: 'ses_1',
      runIds: ['run-abort-1'],
    });
    assert.deepEqual(abortRes, { applied: true });
    const collected = [];
    for await (const f of run.facts) collected.push(f);
    assert.equal(collected.length, 0);
    const term = await run.result();
    assert.equal(term.outcome, 'aborted');
  } finally {
    await h.close();
  }
});
