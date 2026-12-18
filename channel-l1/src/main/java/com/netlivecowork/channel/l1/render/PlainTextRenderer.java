package com.netlivecowork.channel.l1.render;

import com.netlivecowork.channel.contract.ChannelDelivery;
import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.ChannelMessages;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.EventPacket;
import com.netlivecowork.channel.contract.EventPayload;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.InteractionRequiredPayload;
import com.netlivecowork.channel.contract.QuestionItem;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;

/**
 * EventPacket → 纯文本。文本平台无法表达非文本内容或交互动作时必须显式失败（INV-38），
 * 不得丢弃附件、图片或按钮后报告投递成功。渲染只使用包内已存在的展示内容，
 * 不暴露内部引用、目的地或凭证（INV-40）。
 */
public final class PlainTextRenderer {

    /** 平台不能表达必需内容；调用方转换为 UNSUPPORTED_CONTENT，不得静默裁剪。 */
    public static final class UnsupportedContent extends RuntimeException {
        public UnsupportedContent(String message) {
            super(message);
        }
    }

    private PlainTextRenderer() {
    }

    public static String body(ChannelDelivery delivery) {
        return body(delivery, ChannelLocale.ZH);
    }

    public static String body(ChannelDelivery delivery, ChannelLocale locale) {
        var receipt = delivery.completionReceipt();
        if (receipt == null) return body(delivery.packet(), locale);

        boolean en = locale == ChannelLocale.EN;
        var lines = new StringJoiner("\n");
        lines.add(switch (receipt.origin()) {
            case "session_subscription" -> en ? "From session subscription" : "来自会话订阅";
            case "task_subscription" -> en ? "From task subscription" : "来自任务订阅";
            default -> en ? "From session reply" : "来自会话回复";
        });
        addField(lines, en ? "Environment" : "来源环境",
            ChannelMessages.locationLabel(locale, receipt.location(), receipt.hostLabel()), en);
        addField(lines, en ? "Workspace" : "工作空间", receipt.workspaceLabel(), en);
        addField(lines, en ? "Session" : "会话", receipt.sessionLabel(), en);
        addField(lines, en ? "Task type" : "任务类型", receipt.taskScopeLabel(locale), en);
        addField(lines, en ? "Prompt" : "用户提问", receipt.query(), en);
        lines.add((en ? "Status: " : "任务状态：") + receipt.statusLabel(locale));
        if (receipt.result() != null && !receipt.result().isBlank()) {
            lines.add((en ? "Result:\n" : "执行结果：\n") + receipt.result());
        } else {
            lines.add(en ? "Open the original session for execution details." : "可在原会话查看执行详情。");
        }
        return lines.toString();
    }

    private static void addField(StringJoiner lines, String label, String value, boolean en) {
        if (value != null && !value.isBlank()) {
            lines.add(label + (en ? ": " : "：") + value);
        }
    }

    public static String deliveryText(ChannelDelivery delivery) {
        return deliveryText(delivery, ChannelLocale.ZH);
    }

    public static String deliveryText(ChannelDelivery delivery, ChannelLocale locale) {
        String body = body(delivery, locale);
        return delivery.presentation().notification() == null
            ? withSourceLabel(delivery.presentation().sourceLabel(), body) : body;
    }

    /** 渲染正文（不含来源标注）。 */
    public static String body(EventPacket packet) {
        return body(packet, ChannelLocale.ZH);
    }

    public static String body(EventPacket packet, ChannelLocale locale) {
        boolean en = locale == ChannelLocale.EN;
        return switch (packet.payload()) {
            case EventPayload.MessageReady p -> texts(p.message().content());
            case EventPayload.TaskStarted p -> en ? "Task started." : "任务已开始。";
            case EventPayload.TaskProgress p -> progress(p, en);
            case EventPayload.TaskWaiting p -> (en ? "Task waiting" : "任务等待中") + suffix(p.reason(), en) + (en ? "." : "。");
            case EventPayload.TaskCompleted p -> en ? "Task completed." : "任务已完成。";
            case EventPayload.TaskFailed p -> (en ? "Task failed" : "任务失败") + suffix(p.error().message(), en) + (en ? "." : "。");
            case EventPayload.TaskCancelled p -> (en ? "Task cancelled" : "任务已取消") + suffix(p.reason(), en) + (en ? "." : "。");
            case EventPayload.TaskArtifact p -> en
                ? "Task artifacts ready (" + p.fileRefs().size() + " file(s))."
                : "任务产物已就绪，共 " + p.fileRefs().size() + " 个文件。";
            case EventPayload.InteractionRequired p -> required(p.payload(), en);
            case EventPayload.InteractionResolved p -> en
                ? "Interaction resolved (" + outcome(p.outcome(), true) + ")."
                : "人工事项已处理（" + outcome(p.outcome(), false) + "）。";
            case EventPayload.InteractionExpired p -> (en ? "Interaction expired" : "人工事项已过期") + suffix(p.reason(), en) + (en ? "." : "。");
            case EventPayload.InteractionCancelled p -> (en ? "Interaction cancelled" : "人工事项已取消") + suffix(p.reason(), en) + (en ? "." : "。");
        };
    }

    /** INV-40：投递必须保留可信来源展示。 */
    public static String withSourceLabel(String sourceLabel, String body) {
        String prefix = "【" + sourceLabel + "】";
        return body == null || body.isBlank() ? prefix : prefix + "\n" + body;
    }

    /** 正文只允许文本 part；任一部分平台无法表达即整体失败（INV-38）。 */
    private static String texts(List<ContentPart> content) {
        StringBuilder out = new StringBuilder();
        for (ContentPart part : content) {
            if (!(part instanceof ContentPart.Text text)) {
                throw new UnsupportedContent("text-only platform cannot deliver " + part.type().wire() + " content");
            }
            if (!out.isEmpty()) {
                out.append('\n');
            }
            out.append(text.text());
        }
        return out.toString();
    }

    private static String progress(EventPayload.TaskProgress progress, boolean en) {
        StringBuilder out = new StringBuilder(en ? "Task in progress" : "任务进行中");
        if (progress.summary() != null) {
            out.append(en ? ": " : "：").append(progress.summary());
        }
        if (progress.progress() != null) {
            out.append(en ? " (" : "（").append(Math.round(progress.progress() * 100)).append(en ? "%)" : "%）");
        }
        return out.append(en ? '.' : '。').toString();
    }

    private static String required(InteractionRequiredPayload payload, boolean en) {
        StringBuilder out = new StringBuilder();
        String intro = texts(payload.prompt().content());
        if (!intro.isBlank()) {
            out.append(intro).append('\n');
        }
        if (payload.prompt() instanceof InteractionPrompt.Approval approval) {
            out.append(en ? "Action requiring confirmation: " : "需要确认的操作：").append(approval.operation().name());
            if (!approval.operation().arguments().isMissingNode()) {
                out.append(en ? "\nArguments: " : "\n参数：").append(approval.operation().arguments().toPrettyString());
            }
            if (approval.operation().editable()) {
                out.append(en ? " (arguments editable)" : "（参数可编辑）");
            }
            out.append('\n').append(en ? "Allowed responses: " : "允许的回应：").append(responses(approval.allowedResponses(), en));
        } else if (payload.prompt() instanceof InteractionPrompt.Questions questions) {
            int number = 0;
            for (QuestionItem question : questions.questions()) {
                out.append(++number).append(en ? ". Question: " : ". 问题：").append(texts(question.content()));
                appendInput(out, question.input(), en);
                out.append('\n');
            }
            out.append(en ? "Allowed responses: " : "允许的回应：").append(responses(questions.allowedResponses(), en));
        }
        // 文本平台没有按钮：只说明该回应绑定本次事项，不替用户提交（INV-05、INV-59）。
        out.append('\n').append(en
            ? "Please reply in the original session; your response is bound to this item."
            : "请在原会话中回应，回应绑定到本次事项。");
        return out.toString();
    }

    private static void appendInput(StringBuilder out, QuestionItem.Input input, boolean en) {
        if (input instanceof QuestionItem.Input.ChoiceInput choice) {
            if (en) {
                out.append(choice.multiple() ? " (multi-select" : " (single-select");
                if (choice.allowOther()) out.append(", custom text allowed");
                out.append(")");
            } else {
                out.append(choice.multiple() ? "（多选" : "（单选");
                if (choice.allowOther()) out.append("，可填写其他内容");
                out.append("）");
            }
            int number = 0;
            for (QuestionItem.ChoiceOption option : choice.options()) {
                out.append("\n  ").append(++number).append(". ").append(option.label());
                if (option.description() != null) {
                    out.append(en ? ": " : "：").append(option.description());
                }
                if (option.recommended()) {
                    out.append(en ? " (recommended)" : "（推荐）");
                }
            }
        } else {
            out.append(en ? " (free text)" : "（自由文本）");
        }
    }

    private static String responses(Set<InteractionPrompt.AllowedResponse> allowed, boolean en) {
        StringBuilder out = new StringBuilder();
        for (InteractionPrompt.AllowedResponse response : allowed) {
            if (!out.isEmpty()) {
                out.append(en ? ", " : "、");
            }
            out.append(switch (response) {
                case APPROVE -> en ? "Approve" : "批准";
                case REJECT -> en ? "Reject" : "拒绝";
                case ANSWER -> en ? "Answer" : "回答";
            });
        }
        return out.isEmpty() ? (en ? "(unspecified)" : "（未声明）") : out.toString();
    }

    private static String outcome(EventPayload.Outcome outcome, boolean en) {
        return switch (outcome) {
            case APPROVED -> en ? "approved" : "已批准";
            case REJECTED -> en ? "rejected" : "已拒绝";
            case ANSWERED -> en ? "answered" : "已回答";
        };
    }

    private static String suffix(String value, boolean en) {
        return value == null || value.isBlank() ? "" : (en ? ": " : "：") + value;
    }
}
