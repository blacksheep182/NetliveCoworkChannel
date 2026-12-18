package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.ChannelMessages;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.InteractionRespondPayload;
import com.netlivecowork.channel.contract.InteractionResponse;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.QuestionAnswer;
import com.netlivecowork.channel.contract.QuestionItem;
import com.netlivecowork.channel.contract.json.ContentJson;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.RequestRepository;
import java.util.ArrayList;
import java.util.List;

/**
 * 普通文字输入的确定性命令解释（l1-adapter.md §5.2）：只识别完整、确定性的命令语法；
 * 未知或有歧义返回明确错误，不交给模型猜测管理动作。
 */
public final class CommandInterpreter {

    private final DirectoryRepository directory;
    private final RequestRepository requests;
    private final GrantService grants;
    private final UserLocaleService locales;

    public CommandInterpreter(DirectoryRepository directory, RequestRepository requests, GrantService grants) {
        this(directory, requests, grants, UserLocaleService.fixed(ChannelLocale.ZH));
    }

    CommandInterpreter(DirectoryRepository directory, RequestRepository requests, GrantService grants,
                       UserLocaleService locales) {
        this.directory = directory;
        this.requests = requests;
        this.grants = grants;
        this.locales = locales == null ? UserLocaleService.fixed(ChannelLocale.ZH) : locales;
    }

    public record Interpreted(ChannelOperation operation, String rawText) {
    }

    private static final String WS_SPLIT = "[\\s\\p{Zs}]+";

    private static String stripUnicodeSpace(String value) {
        if (value == null) return "";
        return value.replace('\u00A0', ' ').replace("\u200B", "").replace("\uFEFF", "").strip();
    }

    private static String commandText(ChannelOperation.InputSubmit input) {
        return stripUnicodeSpace(input.content().stream().filter(ContentPart.Text.class::isInstance)
            .map(part -> ((ContentPart.Text) part).text()).reduce("", String::concat));
    }

    // Check the wire operation before replay or command interpretation can return personal navigation data.
    static boolean privateNavigation(ChannelOperation operation) {
        if (operation instanceof ChannelOperation.InputSubmit input) {
            if (input.interpretation() != ChannelOperation.Interpretation.COMMAND_AWARE) return false;
            return switch (commandText(input).split(WS_SPLIT, 2)[0]) {
                case "/list", "/workspaces", "/workspace", "/status", "/new", "/use", "/switch" -> true;
                default -> false;
            };
        }
        return operation instanceof ChannelOperation.SessionList || operation instanceof ChannelOperation.WorkspaceList
            || operation instanceof ChannelOperation.WorkspaceSelect || operation instanceof ChannelOperation.SessionSelect
            || operation instanceof ChannelOperation.SelectionGet || operation instanceof ChannelOperation.SessionGet
            || operation instanceof ChannelOperation.SessionCreate;
    }

    /** 非 commandAware 输入或非命令文本原样作为 input.submit 返回。 */
    public Interpreted interpret(String tenantRef, String workspaceRef, String scopeRef, IngressRequest request) {
        ChannelOperation operation = request.operation();
        if (!(operation instanceof ChannelOperation.InputSubmit submit)
            || submit.interpretation() != ChannelOperation.Interpretation.COMMAND_AWARE) {
            return new Interpreted(operation, null);
        }
        String text = commandText(submit);
        if (!text.startsWith("/")) {
            return new Interpreted(operation, null);
        }
        ChannelLocale locale = locales.get(request.identity().callerRef());
        String[] parts = text.split(WS_SPLIT, 3);
        String command = parts[0];
        String first = parts.length > 1 ? parts[1] : "";
        String rest = parts.length > 2 ? parts[2] : "";
        return switch (command) {
            case "/help" -> new Interpreted(new ChannelOperation.CommandHelp(), text);
            case "/lang" -> {
                if (first.isBlank()) {
                    yield new Interpreted(new ChannelOperation.LocaleSet(null), text);
                }
                if (!rest.isBlank()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.langUsage(locale));
                }
                ChannelLocale parsed = ChannelLocale.parse(first);
                if (parsed == null) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.langUsage(locale));
                }
                yield new Interpreted(new ChannelOperation.LocaleSet(parsed.wire()), text);
            }
            case "/new" -> {
                var binding = scopeRef == null ? null : directory.binding(tenantRef, workspaceRef, scopeRef);
                String prompt = stripUnicodeSpace(text.substring(command.length()));
                if (binding == null || binding.sessionWorkspaceRef() == null) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.newRequiresWorkspace(locale));
                }
                if (prompt.isEmpty()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.newRequiresPrompt(locale));
                }
                yield new Interpreted(new ChannelOperation.SessionCreate(
                    binding.sessionWorkspaceRef(), prompt, binding.revision()), text);
            }
            case "/workspaces" -> new Interpreted(new ChannelOperation.WorkspaceList(), text);
            case "/workspace" -> new Interpreted(workspace(tenantRef, workspaceRef, scopeRef, first, locale), text);
            case "/list" -> new Interpreted(new ChannelOperation.SessionList(null, null), text);
            case "/use" -> new Interpreted(select(tenantRef, workspaceRef, scopeRef, first, locale), text);
            case "/switch" -> new Interpreted(switchRecentNotice(tenantRef, workspaceRef, scopeRef,
                request.identity().callerRef(), first, rest, locale), text);
            case "/status" -> new Interpreted(status(tenantRef, workspaceRef, scopeRef, locale), text);
            case "/resume" -> {
                if (!first.isBlank()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.resumeUsage(locale));
                }
                yield new Interpreted(new ChannelOperation.SessionResume(
                    status(tenantRef, workspaceRef, scopeRef, locale).targetRef()), text);
            }
            case "/cancel" -> new Interpreted(cancel(first, rest, locale), text);
            case "/approve", "/reject" -> {
                if (!rest.isBlank() && (!command.equals("/reject") || first.startsWith("#")
                    || requests.interaction(first) == null)) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.approveRejectUsage(locale, command));
                }
                InteractionResponse response = command.equals("/approve")
                    ? new InteractionResponse.Approve(null) : new InteractionResponse.Reject(rest);
                var item = selectInteraction(tenantRef, workspaceRef, scopeRef, request.identity().callerRef(),
                    first, response.kind(), locale);
                yield new Interpreted(new ChannelOperation.InteractionRespond(
                    new InteractionRespondPayload(item.interactionRef(), item.revision(), response)), text);
            }
            case "/answer" -> {
                String selector = "";
                String answerText = text.substring(command.length()).strip();
                if (first.matches("#\\d+") || requests.interaction(first) != null) {
                    selector = first;
                    answerText = rest;
                }
                if (answerText.isBlank()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.answerUsage(locale));
                }
                var item = selectInteraction(tenantRef, workspaceRef, scopeRef, request.identity().callerRef(),
                    selector, "answer", locale);
                InteractionRespondPayload payload = new InteractionRespondPayload(item.interactionRef(),
                    item.revision(), textAnswer(ContentJson.decodePrompt(Json.read(item.promptJson())), answerText, locale));
                yield new Interpreted(new ChannelOperation.InteractionRespond(payload), text);
            }
            default -> throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.unknownCommand(locale, command));
        };
    }

    private ChannelOperation select(String tenantRef, String workspaceRef, String scopeRef,
                                    String argument, ChannelLocale locale) {
        if (scopeRef == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.boundScopeRequired(locale, "/use"));
        }
        DirectoryRepository.BindingRow binding = directory.binding(tenantRef, workspaceRef, scopeRef);
        boolean hasWorkspace = binding != null && binding.sessionWorkspaceRef() != null;
        if (argument.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.useUsage(locale, hasWorkspace));
        }
        String targetRef = argument;
        try {
            int index = Integer.parseInt(argument);
            var targets = directory.navigationList(scopeRef, "session");
            if (index < 1 || index > targets.size()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.useUsage(locale, hasWorkspace));
            }
            targetRef = targets.get(index - 1);
        } catch (NumberFormatException ignored) {
            // 参数已是 targetRef
        }
        long revision = binding == null ? 0L : binding.revision();
        return new ChannelOperation.SessionSelect(targetRef, revision);
    }

    private ChannelOperation switchRecentNotice(String tenantRef, String workspaceRef, String scopeRef,
                                                String callerRef, String argument, String extra, ChannelLocale locale) {
        if (scopeRef == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.boundScopeRequired(locale, "/switch"));
        }
        if (!extra.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.switchUsage(locale));
        }
        var scopeInfo = directory.scope(tenantRef, workspaceRef, scopeRef);
        if (scopeInfo == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.boundScopeRequired(locale, "/switch"));
        }
        if (scopeInfo.shared()) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                ChannelMessages.groupNavigationUnsupported(locale));
        }
        List<String> notices = directory.recentNotices(scopeInfo.entryRef(), callerRef);
        if (notices.isEmpty()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.noRecentNoticeToSwitch(locale));
        }
        int index = 1;
        if (!argument.isBlank()) {
            try {
                index = Integer.parseInt(argument);
            } catch (NumberFormatException ignored) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.switchUsage(locale));
            }
            if (index < 1 || index > notices.size()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.switchIndexInvalid(locale, notices.size()));
            }
        }
        DirectoryRepository.BindingRow binding = directory.binding(tenantRef, workspaceRef, scopeRef);
        long revision = binding == null ? 0L : binding.revision();
        return new ChannelOperation.SessionSelect(notices.get(index - 1), revision, true);
    }

    private ChannelOperation workspace(String tenant, String deployment, String scope,
                                       String argument, ChannelLocale locale) {
        if (scope == null || argument.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.workspaceUsage(locale));
        }
        String ref = argument;
        try {
            int number = Integer.parseInt(argument);
            var items = directory.navigationList(scope, "workspace");
            if (number < 1 || number > items.size()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.workspaceIndexInvalid(locale));
            }
            ref = items.get(number - 1);
        } catch (NumberFormatException ignored) {
            // 参数已是 sessionWorkspaceRef
        }
        var binding = directory.binding(tenant, deployment, scope);
        return new ChannelOperation.WorkspaceSelect(ref, binding == null ? 0 : binding.revision());
    }

    private ChannelOperation.SessionGet status(String tenantRef, String workspaceRef, String scopeRef,
                                               ChannelLocale locale) {
        if (scopeRef == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.boundScopeRequired(locale, "/status"));
        }
        DirectoryRepository.BindingRow binding = directory.binding(tenantRef, workspaceRef, scopeRef);
        if (binding == null || binding.targetRef() == null) {
            boolean hasWorkspace = binding != null && binding.sessionWorkspaceRef() != null;
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.noSessionSelected(locale, hasWorkspace));
        }
        return new ChannelOperation.SessionGet(binding.targetRef());
    }

    private ChannelOperation cancel(String taskRef, String reason, ChannelLocale locale) {
        if (taskRef.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.cancelUsage(locale));
        }
        return new ChannelOperation.TaskCancel(taskRef, reason.isBlank() ? null : reason);
    }

    private RequestRepository.InteractionRow selectInteraction(String tenant, String workspace, String scope,
                                                               String caller, String selector, String kind,
                                                               ChannelLocale locale) {
        // Keep explicit references compatible with earlier clients; normal commands need no internal IDs.
        if (!selector.isBlank() && !selector.startsWith("#")) return interaction(tenant, workspace, selector, locale);
        var binding = scope == null ? null : directory.binding(tenant, workspace, scope);
        if (binding == null || binding.targetRef() == null) {
            boolean hasWorkspace = binding != null && binding.sessionWorkspaceRef() != null;
            throw new ChannelContractException(
                ChannelErrorCode.INVALID_ARGUMENT, ChannelMessages.noSessionSelected(locale, hasWorkspace));
        }
        String target = binding.targetRef();
        var scopeInfo = directory.scope(tenant, workspace, scope);
        if (scopeInfo != null) {
            grants.refreshOwnershipIfDue(tenant, workspace, caller, java.util.List.of(target));
        }
        if (scopeInfo == null || !grants.canAct(tenant, workspace, scopeInfo.entryRef(), caller, target, "target.read")) {
            throw new ChannelContractException(
                ChannelErrorCode.PERMISSION_DENIED, ChannelMessages.sessionAccessExpired(locale));
        }
        var pending = requests.pendingInteractions(tenant, workspace, target).stream()
            .filter(item -> ContentJson.decodePrompt(Json.read(item.promptJson())).allowedResponses().stream()
                .anyMatch(allowed -> allowed.wire().equals(kind))).toList();
        String choiceKind = "interaction:" + Digests.sha256(String.join("\u0000", caller, target, kind));
        if (!selector.isBlank()) {
            var choices = directory.navigationList(scope, choiceKind);
            int number;
            try { number = Integer.parseInt(selector.substring(1)); }
            catch (NumberFormatException e) { number = 0; }
            if (number < 1 || number > choices.size()) {
                throw new ChannelContractException(
                    ChannelErrorCode.INVALID_ARGUMENT, ChannelMessages.interactionNumberInvalid(locale, kind));
            }
            String selected = choices.get(number - 1);
            return pending.stream().filter(item -> interactionChoice(item).equals(selected)).findFirst()
                .orElseThrow(() -> new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                    ChannelMessages.interactionStale(locale)));
        }
        if (pending.isEmpty()) {
            throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                ChannelMessages.noPendingInteraction(locale, kind));
        }
        if (pending.size() == 1) return pending.get(0);
        directory.rememberNavigationList(scope, choiceKind, pending.stream()
            .map(this::interactionChoice).toList());
        StringBuilder message = new StringBuilder(ChannelMessages.multiplePendingHeader(locale));
        for (int i = 0; i < pending.size(); i++) {
            InteractionPrompt prompt = ContentJson.decodePrompt(Json.read(pending.get(i).promptJson()));
            var content = new ArrayList<>(prompt.content());
            if (prompt instanceof InteractionPrompt.Questions questions)
                questions.questions().forEach(question -> content.addAll(question.content()));
            String label = content.stream().filter(part -> part instanceof ContentPart.Text)
                .map(part -> ((ContentPart.Text) part).text()).reduce("", (a, b) -> a + " " + b)
                .strip().replaceAll("\\s+", " ");
            if (label.isBlank() && prompt instanceof InteractionPrompt.Approval approval && approval.operation() != null)
                label = approval.operation().name();
            if (label.isBlank()) label = ChannelMessages.pendingFallbackLabel(locale, kind);
            message.append("\n").append(i + 1).append(". ").append(label.length() > 160 ? label.substring(0, 160) + "…" : label);
        }
        message.append("\n").append(ChannelMessages.multiplePendingFooter(locale, kind));
        throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, message.toString());
    }

    private String interactionChoice(RequestRepository.InteractionRow item) {
        return item.interactionRef() + ":" + item.revision();
    }

    private RequestRepository.InteractionRow interaction(String tenantRef, String workspaceRef,
                                                         String interactionRef, ChannelLocale locale) {
        RequestRepository.InteractionRow interaction = requests.interaction(interactionRef);
        if (interaction == null || !interaction.tenantRef().equals(tenantRef)
            || !interaction.workspaceRef().equals(workspaceRef)) {
            throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                ChannelMessages.interactionStale(locale));
        }
        if (!"PENDING".equals(interaction.status())) {
            throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                ChannelMessages.interactionStale(locale));
        }
        return interaction;
    }

    /**
     * 单题文本兼容映射：选择题按 optionId / 序号 / 标签匹配（多选题支持英文/中文逗号分隔）；
     * 多题必须按显式题号整组提交（如 {@code 1:答案1; 2:答案2}），不做猜测性拆题（INV-47、INV-59、INV-60）。
     */
    private InteractionResponse.Answer textAnswer(InteractionPrompt prompt, String text, ChannelLocale locale) {
        if (!(prompt instanceof InteractionPrompt.Questions questions)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.interactionIsApproval(locale));
        }
        List<QuestionItem> items = questions.questions();
        if (items.size() == 1) {
            return new InteractionResponse.Answer(List.of(parseQuestionAnswer(items.get(0), text, 1, locale)));
        }
        java.util.Map<String, String> byQuestionId = new java.util.LinkedHashMap<>();
        for (String segment : text.split("[;；]")) {
            String trimmed = segment.trim();
            if (trimmed.isEmpty()) continue;
            int sep = indexOfColon(trimmed);
            if (sep <= 0 || sep >= trimmed.length() - 1) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.multiQuestionFormat(locale));
            }
            String key = trimmed.substring(0, sep).trim();
            String value = trimmed.substring(sep + 1).trim();
            QuestionItem matched = resolveQuestionKey(items, key);
            if (matched == null) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.invalidQuestionKey(locale, key, items.size()));
            }
            if (byQuestionId.putIfAbsent(matched.questionId(), value) != null) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.duplicateQuestionKey(locale, key));
            }
        }
        List<QuestionAnswer> answers = new ArrayList<>();
        for (int i = 0; i < items.size(); i++) {
            QuestionItem item = items.get(i);
            String value = byQuestionId.get(item.questionId());
            if (value == null || value.isBlank()) {
                if (item.required()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.missingRequiredQuestion(locale, i + 1));
                }
                continue;
            }
            answers.add(parseQuestionAnswer(item, value, i + 1, locale));
        }
        return new InteractionResponse.Answer(answers);
    }

    private static int indexOfColon(String value) {
        int ascii = value.indexOf(':');
        int full = value.indexOf('：');
        if (ascii < 0) return full;
        if (full < 0) return ascii;
        return Math.min(ascii, full);
    }

    private static QuestionItem resolveQuestionKey(List<QuestionItem> items, String key) {
        if (key.matches("[0-9]+")) {
            int idx = Integer.parseInt(key);
            return (idx >= 1 && idx <= items.size()) ? items.get(idx - 1) : null;
        }
        for (QuestionItem item : items) {
            if (item.questionId().equals(key)) return item;
        }
        return null;
    }

    private static QuestionAnswer parseQuestionAnswer(QuestionItem item, String raw, int index, ChannelLocale locale) {
        String text = raw == null ? "" : raw.trim();
        if (text.isEmpty()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.emptyQuestionAnswer(locale, index));
        }
        if (item.input() instanceof QuestionItem.Input.ChoiceInput choice) {
            String exact = matchChoiceOption(choice, text);
            if (exact != null) {
                return new QuestionAnswer.ChoiceAnswer(item.questionId(), List.of(exact), null);
            }
            if (choice.multiple()) {
                java.util.LinkedHashSet<String> optionIds = new java.util.LinkedHashSet<>();
                List<String> otherTexts = new ArrayList<>();
                for (String part : text.split("[,，]")) {
                    String token = part.trim();
                    if (token.isEmpty()) continue;
                    String matched = matchChoiceOption(choice, token);
                    if (matched != null) optionIds.add(matched);
                    else otherTexts.add(token);
                }
                if (!otherTexts.isEmpty() && !choice.allowOther()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.invalidChoiceAnswer(locale));
                }
                String other = otherTexts.isEmpty() ? null : String.join(", ", otherTexts);
                if (optionIds.isEmpty() && other == null) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.invalidChoiceAnswer(locale));
                }
                return new QuestionAnswer.ChoiceAnswer(item.questionId(), List.copyOf(optionIds), other);
            }
            if (!choice.allowOther()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    ChannelMessages.invalidChoiceAnswer(locale));
            }
            return new QuestionAnswer.ChoiceAnswer(item.questionId(), List.of(), text);
        }
        return new QuestionAnswer.TextAnswer(item.questionId(),
            List.of(new ContentPart.Text("a" + index, text)));
    }

    private static String matchChoiceOption(QuestionItem.Input.ChoiceInput choice, String token) {
        for (int i = 0; i < choice.options().size(); i++) {
            QuestionItem.ChoiceOption option = choice.options().get(i);
            if (option.optionId().equals(token) || option.label().equals(token)
                || String.valueOf(i + 1).equals(token)) {
                return option.optionId();
            }
        }
        return null;
    }
}
