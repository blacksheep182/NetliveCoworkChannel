package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.IngressResolution;
import com.netlivecowork.channel.contract.OperationResult;
import com.netlivecowork.channel.contract.SessionSummary;
import com.netlivecowork.channel.contract.SessionWorkspace;
import com.netlivecowork.channel.contract.VerifiedIngress;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * 验证分步操作引导（/workspaces → /workspace → /list → /use 或 /new）以及中英文语言切换（/lang、/help 与默认语言配置）。
 */
class CommandWorkflowAndLocaleTest {

    private final AtomicInteger seq = new AtomicInteger();

    @Test
    void stepByStepWorkflowHintsFollowCurrentBindingState() {
        TestModule fixture = new TestModule();
        var ws = new SessionWorkspace("sws-alpha", "Alpha", true, "local");
        fixture.backend.creatable = List.of(ws);
        fixture.backend.sessionProjection = target -> new SessionSummary(target, "日报会话", null, true, null, ws);
        fixture.createEntry();

        // 1. 未选工作区时直接发普通消息 -> 提示完整步骤（/workspaces → /workspace → /list / /use / /new），不泄露内部术语
        ChannelResponse plain = sendText(fixture, "alice", "你好");
        String plainMsg = assertRejected(plain, ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(plainMsg.contains("/workspaces"), plainMsg);
        assertTrue(plainMsg.contains("/workspace"), plainMsg);
        assertTrue(plainMsg.contains("/list"), plainMsg);
        assertTrue(plainMsg.contains("/use"), plainMsg);
        assertTrue(plainMsg.contains("/new"), plainMsg);
        assertFalse(plainMsg.contains("targetRef") || plainMsg.contains("scope"), plainMsg);

        // 2. 未选工作区直接发 /use 或 /new 或 /status -> 同样给出完整工作区前置引导
        String useMsg = assertRejected(sendText(fixture, "alice", "/use"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(useMsg.contains("/workspaces") && useMsg.contains("/workspace") && useMsg.contains("/list"), useMsg);
        assertFalse(useMsg.contains("targetRef"), useMsg);

        String newBeforeWs = assertRejected(sendText(fixture, "alice", "/new 帮我总结"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(newBeforeWs.contains("/workspaces") && newBeforeWs.contains("/workspace"), newBeforeWs);

        String statusBeforeWs = assertRejected(sendText(fixture, "alice", "/status"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(statusBeforeWs.contains("/workspaces") && statusBeforeWs.contains("/workspace"), statusBeforeWs);

        // 3. 按步骤选好工作区：/workspaces -> /workspace 1
        assertCompleted(sendText(fixture, "alice", "/workspaces"), OperationResult.WorkspaceList.class);
        assertCompleted(sendText(fixture, "alice", "/workspace 1"), OperationResult.WorkspaceSelect.class);

        // 4. 已选工作区但未选会话时直接发消息 -> 提示下一步（/list → /use 或 /new），不再重复让选工作区
        String plainAfterWs = assertRejected(sendText(fixture, "alice", "继续聊聊"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(plainAfterWs.contains("/list") && plainAfterWs.contains("/use") && plainAfterWs.contains("/new"), plainAfterWs);
        assertFalse(plainAfterWs.contains("/workspaces"), plainAfterWs);

        // 5. 已选工作区但 /new 缺少首条消息 -> 明确提示补充首条消息，不再要求重新选工作区
        String newNoPrompt = assertRejected(sendText(fixture, "alice", "/new"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(newNoPrompt.contains("/new"), newNoPrompt);
        assertFalse(newNoPrompt.contains("/workspaces"), newNoPrompt);

        // 6. /help 返回完整中文使用步骤，不暴露内部引用名
        OperationResult.CommandHelp help = assertCompleted(sendText(fixture, "alice", "/help"), OperationResult.CommandHelp.class);
        assertTrue(help.text().contains("/workspaces") && help.text().contains("/lang zh|en"), help.text());
        assertFalse(help.text().contains("targetRef") || help.text().contains("sessionWorkspaceRef") || help.text().contains("taskRef"), help.text());
    }

    @Test
    void langCommandPersistsPerUserAndSwitchesAllPromptsToEnglish() {
        TestModule fixture = new TestModule();
        fixture.createEntry();

        // 默认中文
        OperationResult.LocaleSet initial = assertCompleted(sendText(fixture, "alice", "/lang"), OperationResult.LocaleSet.class);
        assertEquals("zh", initial.locale());
        assertFalse(initial.updated());
        assertEquals(ChannelLocale.ZH, fixture.adapter.host.ingress().resolveLocale("alice").toCompletableFuture().join());

        // 无效语言返回中文使用提示
        String badLang = assertRejected(sendText(fixture, "alice", "/lang jp"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(badLang.contains("/lang zh") && badLang.contains("/lang en"), badLang);

        // 切换到英文
        OperationResult.LocaleSet switched = assertCompleted(sendText(fixture, "alice", "/lang en"), OperationResult.LocaleSet.class);
        assertEquals("en", switched.locale());
        assertTrue(switched.updated());
        assertEquals(ChannelLocale.EN, fixture.adapter.host.ingress().resolveLocale("alice").toCompletableFuture().join());

        // 后续未选会话提示、/help、/new、未知命令全部切换为英文
        String enPlain = assertRejected(sendText(fixture, "alice", "hello"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(enPlain.contains("No workspace or session is selected yet"), enPlain);
        assertTrue(enPlain.contains("/workspaces") && enPlain.contains("/workspace") && enPlain.contains("/list"), enPlain);

        OperationResult.CommandHelp enHelp = assertCompleted(sendText(fixture, "alice", "/help"), OperationResult.CommandHelp.class);
        assertTrue(enHelp.text().contains("Getting started:") && enHelp.text().contains("/lang zh|en"), enHelp.text());

        String enUnknown = assertRejected(sendText(fixture, "alice", "/foobar"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(enUnknown.contains("Unknown command: /foobar") && enUnknown.contains("/help"), enUnknown);

        // 切回中文
        OperationResult.LocaleSet backZh = assertCompleted(sendText(fixture, "alice", "/lang zh"), OperationResult.LocaleSet.class);
        assertEquals("zh", backZh.locale());
        assertTrue(backZh.updated());
        String zhUnknown = assertRejected(sendText(fixture, "alice", "/foobar"), ChannelErrorCode.INVALID_ARGUMENT);
        assertTrue(zhUnknown.contains("不支持的命令：/foobar"), zhUnknown);
    }

    @Test
    void defaultLocaleSettingAppliesWhenUserHasNoPreference() {
        TestModule fixture = new TestModule();
        L2Module enModule = new L2Module(fixture.db, fixture.clock,
            TestModule.settings().withDefaultLocale(ChannelLocale.EN),
            fixture.catalog, fixture.backend, null);
        assertEquals(ChannelLocale.EN, enModule.userLocale("caller-overseas"));
        enModule.setUserLocale("caller-overseas", ChannelLocale.ZH);
        assertEquals(ChannelLocale.ZH, enModule.userLocale("caller-overseas"));
        enModule.close();
    }

    private ChannelResponse sendText(TestModule fixture, String externalUser, String text) {
        String reqId = "req-" + seq.incrementAndGet();
        VerifiedIngress verified = new VerifiedIngress(
            reqId,
            "fake:" + TestModule.ENTRY,
            new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, externalUser),
            new VerifiedIngress.ExternalScope("chat", externalUser),
            VerifiedIngress.ExternalReplyTarget.personalConversation(externalUser),
            reqId,
            null
        );
        IngressResolution res = fixture.adapter.host.ingress().resolve(verified).toCompletableFuture().join();
        IngressRequest req = new IngressRequest(
            IngressRequest.SUPPORTED_VERSION,
            reqId,
            res.identity(),
            res.routing(),
            new ChannelOperation.InputSubmit(
                null,
                ChannelOperation.Interpretation.COMMAND_AWARE,
                List.of(new ContentPart.Text("p1", text)),
                null
            )
        );
        return fixture.adapter.host.ingress().submit(res.admissionRef(), req).toCompletableFuture().join();
    }

    private static String assertRejected(ChannelResponse response, ChannelErrorCode expected) {
        assertInstanceOf(ChannelResponse.Rejected.class, response, () -> "Expected rejected but got: " + response);
        ChannelResponse.Rejected rejected = (ChannelResponse.Rejected) response;
        assertEquals(expected, rejected.error().errorCode());
        return rejected.error().message();
    }

    private static <T extends OperationResult> T assertCompleted(ChannelResponse response, Class<T> type) {
        assertInstanceOf(ChannelResponse.Completed.class, response, () -> "Expected completed but got: " + response);
        ChannelResponse.Completed completed = (ChannelResponse.Completed) response;
        assertInstanceOf(type, completed.result());
        return type.cast(completed.result());
    }
}
