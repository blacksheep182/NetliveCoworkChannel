package com.netlivecowork.channel.contract.port;

import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.IngressResolution;
import com.netlivecowork.channel.contract.VerifiedIngress;
import com.netlivecowork.channel.contract.WeLinkGroupAudience;
import java.util.concurrent.CompletionStage;

/**
 * 实例限定的入口端口（L1 → L2）。resolve 只签发短期 admissionRef，不代表业务授权通过（INV-08）。
 */
public interface IngressPort {

    CompletionStage<IngressResolution> resolve(VerifiedIngress input);

    CompletionStage<ChannelResponse> submit(String admissionRef, IngressRequest request);

    CompletionStage<ChannelResponse> lookup(String admissionRef, String requestId);

    /** Requires a verified platform roster. A chat message or an admin-supplied list is not a roster. */
    default CompletionStage<Void> reportWeLinkGroupAudience(WeLinkGroupAudience audience) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("WeLink audience"));
    }

    /** Consumes the holder's one-time code received in a verified WeLink group message. */
    default CompletionStage<Void> connectWeLinkGroup(String groupId, String senderAccount, String code) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("WeLink group connection"));
    }

    default CompletionStage<Void> confirmWeLinkGroupMember(String groupId, String senderAccount, String code) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("WeLink group member confirmation"));
    }

    default CompletionStage<Void> closeWeLinkRun(String runId, String toolSessionId) {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    /** 查询外部发送人（或当前入口所有者）的交互语言偏好。 */
    default CompletionStage<com.netlivecowork.channel.contract.ChannelLocale> resolveLocale(String externalSubjectKey) {
        return java.util.concurrent.CompletableFuture.completedFuture(
            com.netlivecowork.channel.contract.ChannelLocale.ZH);
    }

    /** Adapter history capability is only a ceiling; L2 still checks identity and history.read. */
    default CompletionStage<com.netlivecowork.channel.contract.SessionHistory.Page> queryHistory(
            String admissionRef, com.netlivecowork.channel.contract.SessionHistory.Request request) {
        return java.util.concurrent.CompletableFuture.failedFuture(new com.netlivecowork.channel.contract.ChannelContractException(
            com.netlivecowork.channel.contract.ChannelErrorCode.UNSUPPORTED_CAPABILITY, "history query is unavailable"));
    }

    default CompletionStage<com.netlivecowork.channel.contract.SessionAccess.View> getSessionAccess(String admissionRef) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("session access"));
    }
    default CompletionStage<com.netlivecowork.channel.contract.SessionAccess.Saved> saveSessionAccess(String admissionRef,com.netlivecowork.channel.contract.SessionAccess.Save request) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("session access"));
    }
    default CompletionStage<com.netlivecowork.channel.contract.SessionAccess.Saved> lookupSessionAccess(String admissionRef,String requestId) {
        return java.util.concurrent.CompletableFuture.failedFuture(new UnsupportedOperationException("session access"));
    }

    /** 还原预绑定动作；动态答案与草稿属于待补能力。 */
    CompletionStage<ChannelOperation> resolveAction(String admissionRef, String actionRef);
}
