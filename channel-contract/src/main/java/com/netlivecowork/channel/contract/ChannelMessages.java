package com.netlivecowork.channel.contract;

import java.util.List;

/**
 * Channel 面向终端用户的双语（中文 / English）操作提示与文案目录。
 * 规则：面向用户的提示不暴露内部引用名（targetRef / sessionWorkspaceRef / taskRef / scope 等），
 * 并在缺少前置步骤时按 /workspaces → /workspace → /list → /use 或 /new 路径逐步引导。
 */
public final class ChannelMessages {

    private ChannelMessages() {
    }

    private static boolean en(ChannelLocale locale) {
        return locale == ChannelLocale.EN;
    }

    // ---------------------------------------------------------------- 流程引导与帮助

    public static String help(ChannelLocale locale) {
        if (en(locale)) {
            return """
                Getting started:
                1. /workspaces — List available workspaces
                2. /workspace <number> — Select a workspace (e.g. /workspace 1)
                3. /list — List sessions in the current workspace
                4. /use <number> — Switch to a session (e.g. /use 1)
                5. /new <first message> — Create a new session in the current workspace

                Other commands:
                • /switch [number] — Switch to the session from the latest reminder (e.g. /switch or /switch 2)
                • /status — Show the current workspace and session status
                • /resume — Resume the interrupted session
                • /approve — Approve a pending request (use /approve #1 if multiple)
                • /reject [reason] — Reject a pending request (use /reject #1 if multiple)
                • /answer <text> — Answer a pending question (use /answer #1 <text> if multiple)
                • /lang zh|en — Switch language (中文 / English)
                • /help — Show this help""";
        }
        return """
            使用步骤：
            1. /workspaces — 查看可用工作区
            2. /workspace 序号 — 选择工作区（如 /workspace 1）
            3. /list — 查看当前工作区的会话列表
            4. /use 序号 — 切换目标会话（如 /use 1）
            5. /new 首条消息 — 在当前工作区新建会话并发送首条消息

            其他常用命令：
            • /switch [序号] — 一键切换到最近提醒对应的会话（如 /switch 或 /switch 2）
            • /status — 查看当前工作区与会话状态
            • /resume — 恢复当前中断的会话
            • /approve — 同意待处理审批（多条时用 /approve #1）
            • /reject [原因] — 拒绝待处理审批（多条时用 /reject #1）
            • /answer 答案 — 回答待处理问题（多条时用 /answer #1 答案）
            • /lang zh|en — 切换语言（中文 / English）
            • /help — 查看帮助""";
    }

    public static String unknownCommand(ChannelLocale locale, String command) {
        if (en(locale)) {
            return "Unknown command: " + command + ". Send /help to view supported commands and usage steps.";
        }
        return "不支持的命令：" + command + "。发送 /help 查看可用命令和使用步骤。";
    }

    public static String noSessionSelected(ChannelLocale locale, boolean hasWorkspace) {
        if (hasWorkspace) {
            if (en(locale)) {
                return """
                    No session is selected in the current workspace yet. Next steps:
                    1. Send /list to view sessions in this workspace
                    2. Send /use <number> to switch to a session (e.g. /use 1)
                    Or send /new <first message> to create a new session in this workspace.""";
            }
            return """
                当前工作区尚未选择会话，请继续下一步：
                1. 发送 /list 查看当前工作区的会话
                2. 发送 /use 序号 切换会话（如 /use 1）
                或直接发送 /new 首条消息 在当前工作区新建会话。""";
        }
        if (en(locale)) {
            return """
                No workspace or session is selected yet. Please follow these steps:
                1. Send /workspaces to list available workspaces
                2. Send /workspace <number> to select a workspace (e.g. /workspace 1)
                3. Send /list and /use <number> to select a session, or /new <first message> to create one
                (Send /help for all commands, or /lang zh to switch to Chinese)""";
        }
        return """
            尚未选择工作区和会话，请按以下步骤操作：
            1. 发送 /workspaces 查看可用工作区
            2. 发送 /workspace 序号 选择工作区（如 /workspace 1）
            3. 发送 /list 和 /use 序号 切换会话，或发送 /new 首条消息 新建会话
            （发送 /help 查看全部命令，发送 /lang en 可切换英文）""";
    }

    public static String workspaceUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Please send /workspaces first to view available workspaces, then send /workspace <number> (e.g. /workspace 1).";
        }
        return "请先发送 /workspaces 查看可用工作区，再发送 /workspace 序号 选择（例如 /workspace 1）。";
    }

    public static String workspaceIndexInvalid(ChannelLocale locale) {
        if (en(locale)) {
            return "Invalid workspace number. Send /workspaces first, then select a number from the list with /workspace <number>.";
        }
        return "工作区序号无效。请先发送 /workspaces 查看工作区列表，再发送 /workspace 序号 选择对应编号。";
    }

    public static String useUsage(ChannelLocale locale, boolean hasWorkspace) {
        if (!hasWorkspace) {
            if (en(locale)) {
                return """
                    Please select a workspace and session step by step:
                    1. Send /workspaces to list available workspaces
                    2. Send /workspace <number> to select a workspace (e.g. /workspace 1)
                    3. Send /list to view sessions
                    4. Send /use <number> to switch to a session (e.g. /use 1)""";
            }
            return """
                请先按步骤选择工作区和会话：
                1. 发送 /workspaces 查看可用工作区
                2. 发送 /workspace 序号 选择工作区（如 /workspace 1）
                3. 发送 /list 查看会话列表
                4. 发送 /use 序号 切换会话（如 /use 1）""";
        }
        if (en(locale)) {
            return "Send /list first to view sessions in the current workspace, then send /use <number> to switch (e.g. /use 1).";
        }
        return "请先发送 /list 查看当前工作区的会话列表，再发送 /use 序号 切换（例如 /use 1）。";
    }

    public static String newRequiresWorkspace(ChannelLocale locale) {
        if (en(locale)) {
            return """
                Please select a workspace before creating a session:
                1. Send /workspaces to list available workspaces
                2. Send /workspace <number> to select a workspace (e.g. /workspace 1)
                3. Send /new <first message> to create a session""";
        }
        return """
            请先选择工作区，再新建会话：
            1. 发送 /workspaces 查看可用工作区
            2. 发送 /workspace 序号 选择工作区（如 /workspace 1）
            3. 发送 /new 首条消息 新建会话""";
    }

    public static String newRequiresPrompt(ChannelLocale locale) {
        if (en(locale)) {
            return "Please include your first message after /new, for example: /new Summarize today's tasks";
        }
        return "请在 /new 后输入首条消息，例如：/new 帮我整理今天的任务";
    }

    public static String resumeUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Send /resume without arguments to resume the current session (use /list and /use <number> to switch sessions first).";
        }
        return "请直接发送 /resume 恢复当前选中的会话（如需切换会话，请先使用 /list 和 /use 序号）。";
    }

    public static String cancelUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Please provide the task reference after /cancel, or manage running tasks in CoWork.";
        }
        return "请在 /cancel 后指定任务标识，或在 CoWork 中管理运行中的任务。";
    }

    public static String boundScopeRequired(ChannelLocale locale, String command) {
        if (en(locale)) {
            return command + " is only available in a bound chat conversation.";
        }
        return command + " 仅支持在已绑定的会话窗口中使用。";
    }

    public static String crossWorkspaceSession(ChannelLocale locale) {
        if (en(locale)) {
            return "This session belongs to another workspace. Send /workspaces and /workspace <number> to switch workspaces first, then use /list and /use <number>.";
        }
        return "该会话属于其他工作区。请先发送 /workspaces 和 /workspace 序号 切换工作区，再发送 /list 和 /use 序号 选择会话。";
    }

    public static String selectionChanged(ChannelLocale locale) {
        if (en(locale)) {
            return "The current selection has changed. Please run /workspaces or /list again and retry.";
        }
        return "当前选择已发生变化，请重新发送 /workspaces 或 /list 后再选择。";
    }

    public static String groupNavigationUnsupported(ChannelLocale locale) {
        if (en(locale)) {
            return "Group chats do not support browsing or binding personal sessions. Please use direct chat with the assistant.";
        }
        return "当前群聊不支持查看或绑定个人会话，请在与助手的私聊中操作。";
    }

    public static String targetNotAuthorized(ChannelLocale locale) {
        if (en(locale)) {
            return "You do not have permission to access this session. Please check your session authorization in CoWork.";
        }
        return "当前账号没有此会话的操作权限，请在 CoWork 中确认会话授权。";
    }

    public static String workspaceNotAuthorized(ChannelLocale locale) {
        if (en(locale)) {
            return "This workspace has no authorized sessions. Please check workspace permissions in CoWork.";
        }
        return "该工作区暂无已授权的会话，请在 CoWork 中确认工作区权限。";
    }

    public static String coworkHostOffline(ChannelLocale locale) {
        if (en(locale)) {
            return "CoWork host is currently offline. Please make sure CoWork is running and online, then try again.";
        }
        return "CoWork 客户端当前离线，请确认 CoWork 已启动并在线后重试。";
    }

    public static String groupQueueFull(ChannelLocale locale) {
        if (en(locale)) {
            return "This group session already has 3 pending messages. Please wait for the current tasks to finish.";
        }
        return "当前群会话已有 3 条待处理消息，请等待当前任务完成后再试。";
    }

    // ---------------------------------------------------------------- 语言设置（/lang）

    public static String langCurrent(ChannelLocale locale) {
        if (en(locale)) {
            return "Current language: English.\nSend /lang zh to switch to Chinese, or /lang en to keep English.";
        }
        return "当前语言：简体中文。\n发送 /lang en 切换为英文，发送 /lang zh 保持中文。";
    }

    public static String langUpdated(ChannelLocale locale) {
        if (en(locale)) {
            return "Language switched to English.\nSend /help to view commands in English.";
        }
        return "已切换语言为简体中文。\n发送 /help 可查看中文命令说明。";
    }

    public static String langUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Unsupported language. Please use /lang zh (Chinese) or /lang en (English).";
        }
        return "不支持的语言设置，请使用 /lang zh（中文）或 /lang en（英文）。";
    }

    // ---------------------------------------------------------------- 人工审批与问答命令

    public static String approveRejectUsage(ChannelLocale locale, String command) {
        if (en(locale)) {
            return "Use " + command + ", or " + command + " #<number> when multiple pending items exist.";
        }
        return "请使用 " + command + "，有多条待处理项时使用 " + command + " #序号";
    }

    public static String answerUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Use /answer <text>, for example /answer Beijing or /answer 2.";
        }
        return "请使用 /answer 答案，例如 /answer 北京 或 /answer 2";
    }

    public static String sessionAccessExpired(ChannelLocale locale) {
        if (en(locale)) {
            return "Access to the current session has expired. Please run /list and /use <number> to select a session again.";
        }
        return "当前会话的访问权限已失效，请重新发送 /list 和 /use 序号 选择会话。";
    }

    public static String interactionNumberInvalid(ChannelLocale locale, String kind) {
        if (en(locale)) {
            return "Send /" + kind + (kind.equals("answer") ? " <text>" : "")
                + " first, then choose a number from the pending list.";
        }
        return "请先发送 /" + kind + (kind.equals("answer") ? " 答案" : "")
            + "，再从显示的待处理列表中选择编号";
    }

    public static String interactionStale(ChannelLocale locale) {
        if (en(locale)) {
            return "This pending item has changed or was already handled. Send the command again to view the latest list.";
        }
        return "这条待处理项已变化或已被处理，请重新发送命令获取当前列表";
    }

    public static String noPendingInteraction(ChannelLocale locale, String kind) {
        if (en(locale)) {
            return kind.equals("answer")
                ? "There are no pending questions in the current session."
                : "There are no pending approvals in the current session.";
        }
        return kind.equals("answer") ? "当前会话没有等待回答的问题" : "当前会话没有等待处理的审批";
    }

    public static String multiplePendingHeader(ChannelLocale locale) {
        return en(locale)
            ? "There are multiple pending items in this session. Please choose one:"
            : "当前会话有多条待处理项，请选择：";
    }

    public static String pendingFallbackLabel(ChannelLocale locale, String kind) {
        if (en(locale)) {
            return kind.equals("answer") ? "Pending question" : "Pending approval";
        }
        return kind.equals("answer") ? "等待回答的问题" : "等待处理的审批";
    }

    public static String multiplePendingFooter(ChannelLocale locale, String kind) {
        if (en(locale)) {
            return "Use /" + kind + " #1" + (kind.equals("answer") ? " <text>" : "");
        }
        return "使用 /" + kind + " #1" + (kind.equals("answer") ? " 答案" : "");
    }

    public static String interactionIsApproval(ChannelLocale locale) {
        if (en(locale)) {
            return "This pending item is an approval request. Please use /approve or /reject.";
        }
        return "当前待处理项是审批请求，请使用 /approve 或 /reject。";
    }

    public static String multiQuestionFormat(ChannelLocale locale) {
        if (en(locale)) {
            return "For multiple questions, reply with question numbers in the format: 1:answer1; 2:answer2";
        }
        return "多题回答请按「1:答案1; 2:答案2」格式逐题填写（禁止省略题号）";
    }

    public static String invalidQuestionKey(ChannelLocale locale, String key, int total) {
        if (en(locale)) {
            return "Invalid question number: " + key + " (please use 1~" + total + ").";
        }
        return "无效题号或题目标识：" + key + "（请使用 1~" + total + "）";
    }

    public static String duplicateQuestionKey(ChannelLocale locale, String key) {
        if (en(locale)) {
            return "Duplicate answer for question: " + key;
        }
        return "题目重复作答：" + key;
    }

    public static String missingRequiredQuestion(ChannelLocale locale, int index) {
        if (en(locale)) {
            return "Please provide an answer for question " + index + " (format: 1:answer1; 2:answer2).";
        }
        return "请补全第 " + index + " 题答案（格式：1:答案1; 2:答案2）";
    }

    public static String emptyQuestionAnswer(ChannelLocale locale, int index) {
        if (en(locale)) {
            return "Answer for question " + index + " cannot be empty.";
        }
        return "第 " + index + " 题答案不能为空";
    }

    public static String invalidChoiceAnswer(ChannelLocale locale) {
        if (en(locale)) {
            return "Answer does not match any option number or label. Please choose from the listed options.";
        }
        return "答案未匹配任何选项，请输入选项序号或选项名称。";
    }

    // ---------------------------------------------------------------- WeLink 斜杠命令与结果回显

    public record SlashCommand(String command, String description) {}

    public static List<SlashCommand> welinkSlashCommands(ChannelLocale locale) {
        if (en(locale)) {
            return List.of(
                new SlashCommand("/workspaces", "Step 1: List available CoWork workspaces"),
                new SlashCommand("/workspace", "Step 2: Select a workspace by number, e.g. /workspace 1"),
                new SlashCommand("/list", "Step 3: List sessions in the current workspace"),
                new SlashCommand("/use", "Step 4: Switch to a session by number, e.g. /use 1"),
                new SlashCommand("/switch", "Switch to the latest reminder session (or /switch 2)"),
                new SlashCommand("/new", "Create a session in the current workspace, e.g. /new <first message>"),
                new SlashCommand("/status", "View current workspace and session status"),
                new SlashCommand("/resume", "Resume the current interrupted session"),
                new SlashCommand("/approve", "Approve a pending request (use /approve #1 if multiple)"),
                new SlashCommand("/reject", "Reject a pending request (use /reject #1 if multiple)"),
                new SlashCommand("/answer", "Answer a pending question, e.g. /answer 1 or /answer text"),
                new SlashCommand("/lang", "Switch language: /lang zh or /lang en"),
                new SlashCommand("/help", "Show step-by-step usage guide and commands")
            );
        }
        return List.of(
            new SlashCommand("/workspaces", "第1步：查看可用的工作区列表"),
            new SlashCommand("/workspace", "第2步：按序号选择工作区，例如 /workspace 1"),
            new SlashCommand("/list", "第3步：查看当前工作区的会话列表"),
            new SlashCommand("/use", "第4步：按序号切换目标会话，例如 /use 1"),
            new SlashCommand("/switch", "一键切换到最近提醒对应的会话（如 /switch 或 /switch 2）"),
            new SlashCommand("/new", "在当前工作区新建会话，例如 /new 你的第一条消息"),
            new SlashCommand("/status", "查看当前工作区与会话状态"),
            new SlashCommand("/resume", "恢复当前中断的会话"),
            new SlashCommand("/approve", "同意待处理的审批请求（多条时用 /approve #1）"),
            new SlashCommand("/reject", "拒绝待处理的审批请求（多条时用 /reject #1）"),
            new SlashCommand("/answer", "回答待处理的提问，例如 /answer 1 或 /answer 内容"),
            new SlashCommand("/lang", "切换语言：/lang zh（中文）或 /lang en（英文）"),
            new SlashCommand("/help", "查看使用步骤和命令帮助")
        );
    }

    public static String locationTag(ChannelLocale locale, String location) {
        if (location == null || location.isBlank()) return "";
        if ("cloud".equalsIgnoreCase(location)) {
            return en(locale) ? "[Cloud]" : "[云端]";
        }
        if ("local".equalsIgnoreCase(location)) {
            return en(locale) ? "[Local]" : "[本地]";
        }
        return "";
    }

    public static String unnamedWorkspace(ChannelLocale locale) {
        return en(locale) ? "Unnamed workspace" : "未命名工作区";
    }

    public static String unnamedSession(ChannelLocale locale) {
        return en(locale) ? "Unnamed session" : "未命名会话";
    }

    public static String emptyWorkspaces(ChannelLocale locale) {
        if (en(locale)) {
            return "No available workspaces found. Please grant workspace or session access in CoWork first.";
        }
        return "当前没有可用的工作区。请先在 CoWork 中开放工作区或会话权限。";
    }

    public static String workspacesHeader(ChannelLocale locale) {
        return en(locale) ? "Available workspaces:\n" : "可用工作区：\n";
    }

    public static String workspacesFooter(ChannelLocale locale) {
        if (en(locale)) {
            return "Next step: send /workspace 1 to select a workspace.";
        }
        return "下一步：发送 /workspace 1 选择工作区。";
    }

    public static String workspaceSelected(ChannelLocale locale, String display) {
        if (en(locale)) {
            String head = (display != null && !display.isBlank())
                ? "Selected workspace: " + display + "."
                : "Workspace selected.";
            return head + "\nNext step: send /list and /use <number> to switch to a session, or send /new <first message> to create one.";
        }
        String head = (display != null && !display.isBlank())
            ? "已选择工作区：" + display + "。"
            : "已选择工作区。";
        return head + "\n下一步：发送 /list 查看会话并用 /use 序号 切换，或发送 /new 首条消息 新建会话。";
    }

    public static String workspaceUpdated(ChannelLocale locale) {
        return en(locale) ? "Workspace selection updated." : "已更新当前工作区。";
    }

    public static String emptySessions(ChannelLocale locale) {
        if (en(locale)) {
            return "No authorized sessions found here. Send /new <first message> to create one in the current workspace, /workspaces to switch workspaces, or grant session access in CoWork.";
        }
        return "当前没有可用会话。你可以发送 /new 首条消息 在当前工作区新建会话，发送 /workspaces 切换工作区，或在 CoWork 中授权更多会话。";
    }

    public static String sessionsHeader(ChannelLocale locale) {
        return en(locale) ? "Available sessions:\n" : "可用会话列表：\n";
    }

    public static String sessionsFooter(ChannelLocale locale) {
        if (en(locale)) {
            return "Next step: send /use 1 to switch to a session.";
        }
        return "下一步：发送 /use 1 切换目标会话。";
    }

    public static String sessionSelected(ChannelLocale locale, String display) {
        if (en(locale)) {
            String head = (display != null && !display.isBlank())
                ? "Switched to session: " + display + "."
                : "Switched to the selected session.";
            return head + "\nYou can now send messages directly.";
        }
        String head = (display != null && !display.isBlank())
            ? "已切换当前目标会话：" + display + "。"
            : "已切换当前目标会话。";
        return head + "\n现在可以直接发送消息开始对话。";
    }

    public static String sessionCreated(ChannelLocale locale, String display) {
        if (en(locale)) {
            return (display != null && !display.isBlank())
                ? "Created and switched to new session: " + display
                : "Created and switched to a new session.";
        }
        return (display != null && !display.isBlank())
            ? "已创建并切换到新会话：" + display
            : "已创建并切换到新会话。";
    }

    public static String currentSelection(ChannelLocale locale, String display) {
        if (en(locale)) {
            return (display != null && !display.isBlank())
                ? "Current session: " + display
                : "A session is currently bound.";
        }
        return (display != null && !display.isBlank())
            ? "当前目标会话：" + display
            : "当前已绑定目标会话。";
    }

    public static String sessionStatus(ChannelLocale locale, String workspaceDisplay, String sessionDisplay,
                                       SessionExecutionState execution, int pendingInteractions) {
        StringBuilder sb = new StringBuilder();
        if (workspaceDisplay != null && !workspaceDisplay.isBlank()) {
            sb.append(en(locale) ? "Workspace: " : "当前工作区：").append(workspaceDisplay).append("\n");
        }
        sb.append(en(locale) ? "Session: " : "当前会话：")
            .append(sessionDisplay != null && !sessionDisplay.isBlank() ? sessionDisplay : unnamedSession(locale));
        if (execution != null) {
            sb.append("\n").append(en(locale) ? "Status: " : "运行状态：")
                .append(executionStatusLabel(locale, execution));
            boolean needsResume = (execution.input() != null && "resume_required".equals(execution.input().reason()))
                || (execution.input() == null && "interrupted".equals(execution.status()));
            if (needsResume) {
                sb.append("\n").append(en(locale)
                    ? "Tip: send /resume to resume this session."
                    : "提示：可发送 /resume 恢复当前会话。");
            }
        }
        if (pendingInteractions > 0) {
            sb.append("\n").append(en(locale)
                ? "Pending items: " + pendingInteractions + " (use /approve, /reject, or /answer)."
                : "待处理事项：" + pendingInteractions + " 条（可使用 /approve、/reject 或 /answer 处理）。");
        }
        return sb.toString();
    }

    public static String executionStatusLabel(ChannelLocale locale, SessionExecutionState execution) {
        if (execution == null) {
            return en(locale) ? "Unknown" : "状态未知";
        }
        if (execution.input() != null && !execution.input().allowed()) {
            String reason = execution.input().reason();
            if ("running".equals(reason)) return en(locale) ? "Running" : "运行中";
            if ("interaction_required".equals(reason)) return en(locale) ? "Waiting for input" : "等待人工交互";
            if ("resume_required".equals(reason)) return en(locale) ? "Interrupted (resume required)" : "已中断（需恢复）";
            if ("terminated".equals(reason)) return en(locale) ? "Terminated" : "已终止";
        }
        return switch (execution.status()) {
            case "idle" -> en(locale) ? "Idle" : "空闲";
            case "running" -> en(locale) ? "Running" : "运行中";
            case "waiting" -> en(locale) ? "Waiting for input" : "等待人工交互";
            case "completed" -> en(locale) ? "Completed" : "已完成";
            case "failed" -> en(locale) ? "Failed" : "执行失败";
            case "cancelled" -> en(locale) ? "Cancelled" : "已取消";
            case "interrupted" -> en(locale) ? "Interrupted" : "已中断";
            default -> en(locale) ? "Unknown" : "状态未知";
        };
    }

    public static String operationDone(ChannelLocale locale) {
        return en(locale) ? "Operation completed." : "操作已完成。";
    }

    public static String requestRejected(ChannelLocale locale) {
        return en(locale) ? "Request rejected." : "请求被拒绝";
    }

    public static String messageSubmittedUnknown(ChannelLocale locale) {
        return en(locale) ? "Message submitted; status pending confirmation." : "消息已提交，状态待确认。";
    }

    public static String processingFailed(ChannelLocale locale, String detail) {
        if (en(locale)) {
            return "Failed to process request: " + (detail == null || detail.isBlank() ? "unable to handle this message" : detail);
        }
        return "处理失败：" + (detail == null || detail.isBlank() ? "无法处理该消息" : detail);
    }

    public static String taskFailed(ChannelLocale locale, String detail) {
        if (en(locale)) {
            return "Task failed: " + (detail == null || detail.isBlank() ? "execution failed" : detail);
        }
        return "任务失败：" + (detail == null || detail.isBlank() ? "任务执行失败" : detail);
    }

    public static String groupChatDisabled(ChannelLocale locale) {
        return en(locale)
            ? "Group chat mode is not enabled for this WeLink assistant."
            : "当前 WeLink 助手未启用群聊模式。";
    }

    public static String groupBindSuccess(ChannelLocale locale) {
        return en(locale)
            ? "Target group verified. Please return to CoWork desktop to confirm."
            : "已验证目标群，请返回 CoWork 桌面端确认。";
    }

    public static String groupBindFailed(ChannelLocale locale) {
        return en(locale)
            ? "Could not verify the group binding code. Please check in CoWork desktop and try again."
            : "未能验证群连接码，请在 CoWork 桌面端检查后重试。";
    }

    public static String groupJoinSuccess(ChannelLocale locale) {
        return en(locale) ? "Group membership confirmed." : "已确认群成员身份。";
    }

    public static String groupJoinFailed(ChannelLocale locale) {
        return en(locale)
            ? "Could not confirm group membership. Please verify the invitation and your account."
            : "未能确认群成员身份，请检查邀请与本人账号。";
    }

    public static String desktopOnlyApproval(ChannelLocale locale, String sourceLabel, String operationName, String body) {
        StringBuilder sb = new StringBuilder();
        if (sourceLabel != null && !sourceLabel.isBlank()) {
            sb.append("[").append(sourceLabel).append("] ");
        }
        sb.append(en(locale) ? "Pending approval" : "待审批操作");
        if (operationName != null && !operationName.isBlank()) {
            sb.append(en(locale) ? " (" + operationName + ")" : "（" + operationName + "）");
        }
        if (body != null && !body.isBlank()) {
            sb.append("\n").append(body);
        }
        sb.append("\n").append(en(locale)
            ? "For security reasons, this action can only be approved in CoWork desktop. To reject it, send /reject."
            : "出于安全策略，该操作仅支持在 CoWork 桌面端批准；如需拒绝，请发送 /reject。");
        return sb.toString();
    }

    public static String proactiveReceiptHeader(ChannelLocale locale, String sessionLabel, String taskScopeLabel, String statusLabel) {
        return proactiveReceiptHeader(locale, null, null, null, sessionLabel, taskScopeLabel, statusLabel);
    }

    public static String sourceContextLine(ChannelLocale locale, String location, String hostLabel,
                                           String workspaceLabel, String sessionLabel) {
        String envTag = locationBadge(locale, location, hostLabel);
        String ws = (workspaceLabel == null || workspaceLabel.isBlank()) ? null : workspaceLabel.trim();
        String session = (sessionLabel == null || sessionLabel.isBlank()) ? "CoWork" : sessionLabel.trim();
        StringBuilder sb = new StringBuilder();
        if (!envTag.isBlank()) {
            sb.append(envTag).append(' ');
        }
        if (ws != null) {
            sb.append(ws).append(" / ").append(session);
        } else {
            sb.append(session);
        }
        return sb.toString();
    }

    public static String locationLabel(ChannelLocale locale, String location, String hostLabel) {
        String host = (hostLabel == null || hostLabel.isBlank()) ? null : hostLabel.trim();
        if (location == null || location.isBlank()) {
            return host == null ? "" : host;
        }
        boolean cloud = "cloud".equalsIgnoreCase(location.trim());
        String base = cloud ? (en(locale) ? "Cloud" : "云端") : (en(locale) ? "Local" : "本地");
        return host != null && !cloud ? base + " · " + host : base;
    }

    public static String locationBadge(ChannelLocale locale, String location, String hostLabel) {
        String label = locationLabel(locale, location, hostLabel);
        return label.isBlank() ? "" : "[" + label + "]";
    }

    public static String proactiveReceiptHeader(ChannelLocale locale, String location, String hostLabel,
                                                String workspaceLabel, String sessionLabel,
                                                String taskScopeLabel, String statusLabel) {
        String context = sourceContextLine(locale, location, hostLabel, workspaceLabel, sessionLabel);
        String task = (taskScopeLabel == null || taskScopeLabel.isBlank())
            ? (en(locale) ? "Task" : "任务")
            : taskScopeLabel;
        if (workspaceLabel != null && !workspaceLabel.isBlank()
                || (location != null && !location.isBlank())
                || (hostLabel != null && !hostLabel.isBlank())) {
            return context + "\n" + task + " · " + statusLabel;
        }
        if (en(locale)) {
            return "[" + context + "] " + task + " " + statusLabel;
        }
        return "[" + context + "] " + task + statusLabel;
    }

    public static String switchHint(ChannelLocale locale, boolean alreadySelected) {
        if (alreadySelected) {
            return en(locale)
                ? "You are already in this session. Reply directly to continue."
                : "当前已在此会话中，可直接回复继续。";
        }
        return en(locale)
            ? "Current session unchanged. Send /switch to switch to this session and continue."
            : "当前会话未切换。发送 /switch 可一键切换到此会话继续对话。";
    }

    public static String switchUsage(ChannelLocale locale) {
        if (en(locale)) {
            return "Send /switch to switch to the latest reminder session, or /switch <number> (e.g. /switch 2).";
        }
        return "发送 /switch 切换到最近一条提醒对应的会话，或发送 /switch 序号（如 /switch 2）。";
    }

    public static String noRecentNoticeToSwitch(ChannelLocale locale) {
        if (en(locale)) {
            return "No recent reminder session is available to switch to. Use /workspaces and /list to choose a session.";
        }
        return "暂无可一键切换的最近提醒会话。可发送 /workspaces 和 /list 选择会话。";
    }

    public static String switchIndexInvalid(ChannelLocale locale, int max) {
        if (en(locale)) {
            return "Invalid reminder number (available: 1.." + max + "). Send /switch to open the latest one.";
        }
        return "提醒序号无效（可选范围：1.." + max + "）。直接发送 /switch 可切换到最近一条提醒会话。";
    }

    public static String interactionClosedElsewhere(ChannelLocale locale, boolean question, String reasonKind) {
        String kind = reasonKind == null ? "resolved" : reasonKind;
        if (en(locale)) {
            String subject = question ? "This question" : "This approval";
            return switch (kind) {
                case "cancelled" -> subject + " was cancelled; no further action is needed.";
                case "expired" -> subject + " has expired; no further action is needed.";
                default -> subject + " was already handled on another client; no further action is needed.";
            };
        }
        String subject = question ? "该提问" : "该审批";
        return switch (kind) {
            case "cancelled" -> subject + "已取消，无需重复操作。";
            case "expired" -> subject + "已过期，无需重复操作。";
            default -> subject + "已在其他端处理，无需重复选择。";
        };
    }

    public static String interactionAlreadyHandled(ChannelLocale locale, boolean question) {
        if (en(locale)) {
            return question
                ? "This question was already handled on another client or is no longer active."
                : "This approval was already handled on another client or is no longer active.";
        }
        return question
            ? "该提问已在其他端处理或已失效，无需重复提交。"
            : "该审批已在其他端处理或已失效，无需重复操作。";
    }

    public static String sourcesHeader(ChannelLocale locale) {
        return en(locale) ? "Sources:" : "参考来源：";
    }

    public static String sourcesMore(ChannelLocale locale, int remaining) {
        return en(locale)
            ? "… and " + remaining + " more in CoWork"
            : "… 其余 " + remaining + " 条请在 CoWork 查看";
    }
}
