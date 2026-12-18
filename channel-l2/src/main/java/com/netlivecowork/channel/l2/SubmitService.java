package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.Actor;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelError;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.ChannelMessage;
import com.netlivecowork.channel.contract.ChannelMessages;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.CommandPacket;
import com.netlivecowork.channel.contract.CommandPayload;
import com.netlivecowork.channel.contract.CommandType;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.Correlation;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.InteractionRespondPayload;
import com.netlivecowork.channel.contract.InteractionResponse;
import com.netlivecowork.channel.contract.Layer;
import com.netlivecowork.channel.contract.OperationResult;
import com.netlivecowork.channel.contract.PacketContext;
import com.netlivecowork.channel.contract.Producer;
import com.netlivecowork.channel.contract.ReceiptPayload;
import com.netlivecowork.channel.contract.QuestionAnswer;
import com.netlivecowork.channel.contract.QuestionItem;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.ContentJson;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.infra.Ids;
import com.netlivecowork.channel.l2.store.DeliveryRepository;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.netlivecowork.channel.l2.store.RequestRepository;
import java.time.Clock;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 请求受理：去重、鉴权、逻辑目标选择、不可变规范指令与同事务的默认回复关系（INV-14～18）。
 * 网络调用一律在事务外执行（INV-20）。
 */
public final class SubmitService {

    private final NavigationService navigation;
    private final SessionCreationService creation;
    private final Db db;
    private final Clock clock;
    private final L2Settings settings;
    private final DirectoryRepository directory;
    private final RequestRepository requests;
    private final DeliveryRepository deliveries;
    private final CommandInterpreter interpreter;
    private final BackendDispatcher dispatcher;
    private final GrantService grants;
    private final WelinkGroupAccess welinkGroups;
    private final UserLocaleService locales;
    private final com.netlivecowork.channel.contract.port.AdapterCatalog catalog;

    public SubmitService(Db db, Clock clock, L2Settings settings, DirectoryRepository directory,
                         RequestRepository requests, DeliveryRepository deliveries,
                         CommandInterpreter interpreter, BackendDispatcher dispatcher, GrantService grants,
                         com.netlivecowork.channel.contract.port.AdapterCatalog catalog, WelinkGroupAccess welinkGroups) {
        this(db, clock, settings, directory, requests, deliveries, interpreter, dispatcher, grants, catalog,
            welinkGroups, UserLocaleService.fixed(settings == null ? ChannelLocale.ZH : settings.defaultLocale()));
    }

    SubmitService(Db db, Clock clock, L2Settings settings, DirectoryRepository directory,
                  RequestRepository requests, DeliveryRepository deliveries,
                  CommandInterpreter interpreter, BackendDispatcher dispatcher, GrantService grants,
                  com.netlivecowork.channel.contract.port.AdapterCatalog catalog, WelinkGroupAccess welinkGroups,
                  UserLocaleService locales) {
        this.db = db;
        this.clock = clock;
        this.settings = settings;
        this.directory = directory;
        this.requests = requests;
        this.deliveries = deliveries;
        this.interpreter = interpreter;
        this.dispatcher = dispatcher;
        this.grants = grants;
        this.welinkGroups = welinkGroups;
        this.locales = locales == null ? UserLocaleService.fixed(ChannelLocale.ZH) : locales;
        this.catalog = catalog;
        this.navigation = new NavigationService(db,directory,grants,dispatcher);
        this.creation = new SessionCreationService(db,clock,directory,dispatcher,grants,requests,settings);
    }

    /** 受理上下文：已校验归属的接入与 admission（admission 不代表业务授权通过，INV-08）。 */
    public record Submission(EntryConfig entry, DirectoryRepository.AdmissionRow admission) {
    }

    public ChannelResponse submit(Submission submission, IngressRequest request) {
        return grants.withEntryPermissions(submission.entry().entryRef(), false, () -> submitScoped(submission, request));
    }

    private ChannelResponse submitScoped(Submission submission, IngressRequest request) {
        EntryConfig entry = submission.entry();
        DirectoryRepository.AdmissionRow admission = submission.admission();
        String tenant = entry.tenantRef();
        String workspace = entry.workspaceRef();
        String scopeRef = request.routing().scopeRef() != null
            ? request.routing().scopeRef() : admission.scopeRef();
        if (admission.scopeRef() != null && !admission.scopeRef().equals(scopeRef)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "scope is outside the admission binding");
        }
        String replyTarget = request.routing().replyTargetRef() != null
            ? request.routing().replyTargetRef() : admission.replyTargetRef();
        if (admission.replyTargetRef() != null && !admission.replyTargetRef().equals(replyTarget)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "reply target is outside the admission binding");
        }
        DirectoryRepository.ScopeRow admittedScope = scopeRef == null ? null
            : directory.scope(tenant, workspace, scopeRef);
        if (admittedScope != null && admittedScope.shared() && !isGroupChatAllowed(entry)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "shared group scopes are not supported");
        }

        ChannelLocale locale = locales.get(admission.callerRef());
        if (admittedScope != null && admittedScope.shared() && CommandInterpreter.privateNavigation(request.operation())) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                ChannelMessages.groupNavigationUnsupported(locale));
        }
        requireWelinkGroupAction(entry, admission, admittedScope, request.operation());

        RequestFingerprint fingerprint = fingerprint(entry, admission, request);
        ChannelResponse recorded = replayIfRecorded(fingerprint, "requestId was already accepted with different content");
        if (recorded != null) {
            return recorded;
        }

        if(creation.exists(entry,admission.callerRef(),request.requestId()) && !(request.operation() instanceof ChannelOperation.SessionCreate)
            && !(request.operation() instanceof ChannelOperation.InputSubmit input && input.interpretation()==ChannelOperation.Interpretation.COMMAND_AWARE && input.content().stream().anyMatch(p->p instanceof ContentPart.Text text && text.text().strip().startsWith("/new "))))
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,"Request ID belongs to a session creation");
        CommandInterpreter.Interpreted interpreted = interpreter.interpret(tenant, workspace, scopeRef, request);
        ChannelOperation operation = interpreted.operation();
        if ((operation instanceof ChannelOperation.SessionCreate || operation instanceof ChannelOperation.SelectionGet || operation instanceof ChannelOperation.SessionGet || operation instanceof ChannelOperation.SessionList || operation instanceof ChannelOperation.WorkspaceList || operation instanceof ChannelOperation.WorkspaceSelect)
            && AdapterQueryPolicy.access(catalog,entry)==com.netlivecowork.channel.contract.adapter.AdapterCapabilities.HistoryAccess.NONE)
            throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,"This adapter does not expose session queries");
        // No backend IO inside local()'s write transaction.
        List<com.netlivecowork.channel.contract.SessionSummary> metadata =
            operation instanceof ChannelOperation.WorkspaceList || operation instanceof ChannelOperation.WorkspaceSelect || operation instanceof ChannelOperation.SessionList
                ? navigation.read(entry,admission.callerRef(),null)
                : operation instanceof ChannelOperation.SessionSelect select ? navigation.read(entry,admission.callerRef(),select.targetRef()) : List.of();
        if(operation instanceof ChannelOperation.SessionCreate create) {
            requirePrivateScope(entry,tenant,workspace,scopeRef);
            return creation.submit(entry,admission,request,scopeRef,replyTarget,create,()->requireBindingCurrent(entry,admission));
        }
        if (operation instanceof ChannelOperation.SelectionGet) {
            String bound = boundTarget(tenant, workspace, scopeRef);
            if (bound != null) {
                grants.refreshOwnershipIfDue(tenant, workspace, admission.callerRef(), List.of(bound));
            }
        }
        return switch (operation) {
            case ChannelOperation.CommandHelp help -> local(entry, admission, request, scopeRef, help,
                () -> new OperationResult.CommandHelp(ChannelMessages.help(locales.get(admission.callerRef()))));
            case ChannelOperation.LocaleSet set -> local(entry, admission, request, scopeRef, set, () -> {
                if (set.locale() == null) {
                    return new OperationResult.LocaleSet(locales.get(admission.callerRef()).wire(), false);
                }
                ChannelLocale updated = locales.set(admission.callerRef(),
                    ChannelLocale.parseOrDefault(set.locale(), locales.defaultLocale()));
                return new OperationResult.LocaleSet(updated.wire(), true);
            });
            case ChannelOperation.SelectionGet get -> local(entry,admission,request,scopeRef,get,()-> {
                requirePrivateScope(entry,tenant,workspace,scopeRef);
                return new OperationResult.SelectionGet(navigation.current(entry,scopeRef,admission.callerRef()));
            });
            case ChannelOperation.WorkspaceList list -> local(entry,admission,request,scopeRef,list,()-> {
                requirePrivateScope(entry,tenant,workspace,scopeRef);
                return navigation.list(entry,scopeRef,admission.callerRef(),metadata);
            });
            case ChannelOperation.WorkspaceSelect select -> local(entry,admission,request,scopeRef,select,()-> {
                requirePrivateScope(entry,tenant,workspace,scopeRef);
                return navigation.select(entry,scopeRef,admission.callerRef(),select,metadata,locale);
            });
            case ChannelOperation.SessionSelect select -> local(entry, admission, request, scopeRef, select,
                () -> selectResult(tenant, workspace, scopeRef, select, admission, metadata, locale));
            case ChannelOperation.SessionList list -> local(entry, admission, request, scopeRef, list,
                () -> sessionListResult(list, entry, scopeRef, admission.callerRef(), metadata));
            default -> backend(entry, admission, request, scopeRef, replyTarget, admittedScope, operation, locale);
        };
    }

    public ChannelResponse lookup(EntryConfig entry, String callerRef, long epoch, String requestId) {
        return grants.withEntryPermissions(entry.entryRef(), false,
            () -> lookupScoped(entry, callerRef, epoch, requestId));
    }

    int reconcileCreation(EntryRepository entries) {
        return creation.reconcileNext(entries);
    }

    private ChannelResponse lookupScoped(EntryConfig entry, String callerRef, long epoch, String requestId) {
        var created=creation.lookup(entry,callerRef,requestId);if(created!=null)return created;
        RequestRepository.InboxRow row = requests.inboxByRequest(entry.entryRef(), epoch, callerRef, requestId);
        if (row == null) {
            return new ChannelResponse.Unknown(requestId, null, ChannelError.of(
                ChannelErrorCode.REQUEST_NOT_FOUND, "no accepted record for this requestId"));
        }
        return replay(row, requestId);
    }

    private ChannelResponse replay(RequestRepository.InboxRow row, String requestId) {
        if (row.responseJson() != null) {
            ChannelResponse response = PacketJson.decChannelResponse(row.responseJson());
            if (response instanceof ChannelResponse.Accepted accepted
                && row.status() == RequestRepository.OperationStatus.DISPATCHED) {
                // Migrate the projection of older accepted receipts using the persisted dispatch fact,
                // never by inferring acceptance from the current session state.
                response = new ChannelResponse.Accepted(requestId, accepted.operationRef(), accepted.taskRef(),
                    ReceiptPayload.AcceptedBy.AGENT);
            }
            if (response instanceof ChannelResponse.Completed completed) {
                refreshReplayTargets(row, completed);
                if(completed.result() instanceof OperationResult.SessionCreate create && !grants.canAct(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef(),create.session().targetRef(),"target.read"))
                    return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Created session access was revoked"));
                if (completed.result() instanceof OperationResult.WorkspaceList list) {
                    var allowed=navigation.visibleWorkspaces(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef());
                    var selection=list.selection();
                    if(selection.sessionWorkspaceRef()!=null && !allowed.contains(selection.sessionWorkspaceRef()))
                        return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Original workspace authorization was revoked; query current selection"));
                    if(selection.targetRef()!=null && !grants.canAct(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef(),selection.targetRef(),"target.read"))
                        return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Original selection authorization was revoked; query current selection"));
                    return new ChannelResponse.Completed(requestId,new OperationResult.WorkspaceList(list.items().stream().filter(w->allowed.contains(w.sessionWorkspaceRef())).toList(),selection));
                }
                if (completed.result() instanceof OperationResult.SelectionGet get) {
                    var selected=get.selection();
                    if(selected.sessionWorkspaceRef()!=null && !navigation.visibleWorkspaces(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef()).contains(selected.sessionWorkspaceRef())
                        || selected.targetRef()!=null && !grants.canAct(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef(),selected.targetRef(),"target.read"))
                        return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Original selection authorization was revoked; query current selection"));
                }
                if (completed.result() instanceof OperationResult.SessionSelect select && !grants.canAct(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef(),select.targetRef(),"target.read"))
                    return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Original selection authorization was revoked"));
                if (completed.result() instanceof OperationResult.WorkspaceSelect select && !navigation.visibleWorkspaces(row.tenantRef(),row.workspaceRef(),row.entryRef(),row.callerRef()).contains(select.selection().sessionWorkspaceRef()))
                    return new ChannelResponse.Rejected(requestId,ChannelErrorCode.PERMISSION_DENIED.error("Original workspace authorization was revoked"));
                if (completed.result() instanceof OperationResult.SessionList list) {
                    return new ChannelResponse.Completed(requestId, new OperationResult.SessionList(
                        list.items().stream().filter(item -> grants.canAct(row.tenantRef(), row.workspaceRef(), row.entryRef(), row.callerRef(), item.targetRef(), "target.read"))
                            .toList(), list.nextCursor()));
                }
                if (row.status() != RequestRepository.OperationStatus.LOCAL_DONE && !grants.current(row.operationRef()))
                    return new ChannelResponse.Rejected(requestId, ChannelError.of(ChannelErrorCode.PERMISSION_DENIED,
                        "original result authorization is no longer valid"));
            }
            return response;
        }
        if (row.status() == RequestRepository.OperationStatus.UNKNOWN) {
            return new ChannelResponse.Unknown(requestId, row.operationRef(),
                ChannelErrorCode.OUTCOME_UNKNOWN.error("The original dispatch outcome is unknown"));
        }
        return new ChannelResponse.Accepted(requestId, row.operationRef(), null);
    }

    private void refreshReplayTargets(RequestRepository.InboxRow row, ChannelResponse.Completed completed) {
        var targets = new java.util.ArrayList<String>();
        OperationResult result = completed.result();
        if (result instanceof OperationResult.SessionCreate create && create.session() != null) {
            targets.add(create.session().targetRef());
        } else if (result instanceof OperationResult.WorkspaceList list
                && list.selection() != null && list.selection().targetRef() != null) {
            targets.add(list.selection().targetRef());
        } else if (result instanceof OperationResult.SelectionGet get
                && get.selection() != null && get.selection().targetRef() != null) {
            targets.add(get.selection().targetRef());
        } else if (result instanceof OperationResult.SessionSelect select && select.targetRef() != null) {
            targets.add(select.targetRef());
        } else if (result instanceof OperationResult.SessionList list && list.items() != null) {
            for (var item : list.items()) {
                if (item != null && item.targetRef() != null) {
                    targets.add(item.targetRef());
                }
            }
        }
        if (row.status() != RequestRepository.OperationStatus.LOCAL_DONE && row.commandJson() != null) {
            try {
                String targetRef = PacketJson.decCommand(row.commandJson()).context().targetRef();
                if (targetRef != null && !targetRef.isBlank()) {
                    targets.add(targetRef);
                }
            } catch (RuntimeException ignored) {
                // Ignore malformed historical command JSON during best-effort pre-refresh.
            }
        }
        if (!targets.isEmpty()) {
            grants.refreshOwnershipIfDue(row.tenantRef(), row.workspaceRef(), row.callerRef(), targets);
        }
    }

    private record RequestFingerprint(String requestId, String dedupeKey, String digest) {
    }

    private static RequestFingerprint fingerprint(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                                  IngressRequest request) {
        return new RequestFingerprint(request.requestId(), requestKey(entry, admission.callerRef(), request.requestId()),
            Digests.sha256(Json.write(PacketJson.enc(request))));
    }

    private ChannelResponse replayIfRecorded(RequestFingerprint fingerprint, String conflictMessage) {
        var recorded = requests.inboxByDedupe(fingerprint.dedupeKey());
        if (recorded == null) {
            return null;
        }
        if (!fingerprint.digest().equals(recorded.requestDigest())) {
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT, conflictMessage);
        }
        return replay(recorded, fingerprint.requestId());
    }

    static String requestKey(EntryConfig entry,String caller,String requestId) {
        return String.join("\u0000",entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),String.valueOf(entry.accountBindingEpoch()),caller,requestId);
    }

    // ---- 本地操作（L2 执行） ----------------------------------------------------------

    private OperationResult selectResult(String tenant, String workspace, String scopeRef,
                                         ChannelOperation.SessionSelect select,
                                         DirectoryRepository.AdmissionRow admission,
                                         List<com.netlivecowork.channel.contract.SessionSummary> metadata,
                                         ChannelLocale locale) {
        if (scopeRef == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                ChannelMessages.boundScopeRequired(locale, "/use"));
        }
        DirectoryRepository.ScopeRow scope = requireScope(tenant, workspace, scopeRef);
        DirectoryRepository.TargetRow target = requireTarget(tenant, workspace, admission.entryRef(), select.targetRef(), admission.callerRef(), "session.select", locale);
        requireTarget(tenant, workspace, admission.entryRef(), select.targetRef(), admission.callerRef(), "target.read", locale);
        if (scope.shared()) throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "verified shared membership is required");
        var item=metadata.stream().filter(s->select.targetRef().equals(s.targetRef())).findFirst()
            .orElseThrow(()->new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, ChannelMessages.targetNotAuthorized(locale)));
        var prior=directory.binding(tenant,workspace,scopeRef);
        String sessionWorkspace=item.workspace()==null?null:item.workspace().sessionWorkspaceRef();
        if(!select.allowWorkspaceChange() && prior!=null && prior.sessionWorkspaceRef()!=null
                && !prior.sessionWorkspaceRef().equals(sessionWorkspace))
            throw new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT, ChannelMessages.crossWorkspaceSession(locale));
        boolean updated = directory.compareAndSetSelection(tenant, workspace, scopeRef, sessionWorkspace,target.targetRef(),
            select.expectedBindingRevision(), admission.callerRef());
        if (!updated) {
            throw new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT,
                ChannelMessages.selectionChanged(locale));
        }
        DirectoryRepository.BindingRow binding = directory.binding(tenant, workspace, scopeRef);
        return new OperationResult.SessionSelect(scopeRef, target.targetRef(),
            binding == null ? 1L : binding.revision(), sessionWorkspace);
    }

    private static boolean isGroupChatAllowed(EntryConfig entry) {
        return entry != null && entry.settings() != null
            && entry.settings().path("groupChatEnabled").asBoolean(false);
    }

    private void requireWelinkGroupAction(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                         DirectoryRepository.ScopeRow scope, ChannelOperation operation) {
        if (scope == null || !scope.shared() || !WelinkGroupAccess.ADAPTER.equals(entry.adapterType())) return;
        if (!WelinkGroupAccess.SCOPE.equals(scope.namespace()) || !entry.entryRef().equals(scope.entryRef())
            || scope.accountBindingEpoch() != entry.accountBindingEpoch()) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The WeLink group scope is invalid");
        }
        welinkGroups.requireActor(entry, scope.externalKey(), admission.identitySubjectKey(), admission.callerRef(), groupAction(operation));
    }

    private static WelinkGroupAccess.Action groupAction(ChannelOperation operation) {
        return switch (operation) {
            case ChannelOperation.InputSubmit ignored -> WelinkGroupAccess.Action.SUBMIT;
            case ChannelOperation.InteractionRespond respond -> respond.payload().response() instanceof InteractionResponse.Answer
                ? WelinkGroupAccess.Action.ANSWER : WelinkGroupAccess.Action.APPROVE;
            default -> throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "This operation is unavailable in a WeLink group");
        };
    }

    private static boolean isWelinkGroup(EntryConfig entry, DirectoryRepository.ScopeRow scope) {
        return scope != null && scope.shared() && WelinkGroupAccess.ADAPTER.equals(entry.adapterType());
    }

    private void requirePrivateScope(EntryConfig entry,String tenant,String workspace,String scope) {
        if(scope==null)throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Navigation requires an interaction scope");
        if(requireScope(tenant,workspace,scope).shared() && !isGroupChatAllowed(entry))
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Verified shared membership is required");
    }

    void ensureCompletionSource(EntryConfig entry, String caller, String target) {
        navigation.ensureSource(entry, caller, target);
    }

    private DirectoryRepository.ScopeRow requireScope(String tenant, String workspace, String scopeRef) {
        DirectoryRepository.ScopeRow scope = directory.scope(tenant, workspace, scopeRef);
        if (scope == null) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "unknown scope");
        }
        return scope;
    }

    private DirectoryRepository.TargetRow requireTarget(String tenant, String workspace, String entryRef, String targetRef,
                                                        String callerRef, String action, ChannelLocale locale) {
        DirectoryRepository.TargetRow target = directory.target(targetRef);
        if (target == null || !target.tenantRef().equals(tenant) || !target.workspaceRef().equals(workspace)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                ChannelMessages.targetNotAuthorized(locale));
        }
        // 有可信归属时：所有者本人，或覆盖该动作的有效个人 Grant 才放行（v2.11 §2.4）。
        if (!grants.canAct(tenant, workspace, entryRef, callerRef, targetRef, action)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                ChannelMessages.targetNotAuthorized(locale));
        }
        return target;
    }

    private void requireBoundCaller(String callerRef) {
        if (callerRef == null || callerRef.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "caller is not bound");
        }
    }

    /** 事务内复验原绑定仍有效（同 entry、账号代次、绑定版本与 caller）。 */
    private void requireBindingCurrent(EntryConfig entry, DirectoryRepository.AdmissionRow admission) {
        if (admission.identityAccountBindingEpoch() != entry.accountBindingEpoch()) {
            throw new ChannelContractException(ChannelErrorCode.IDENTITY_UNBOUND,
                "account binding epoch changed since this admission was issued");
        }
        DirectoryRepository.IdentityBinding current = directory.identity(entry.entryRef(),
            admission.identityAccountBindingEpoch(), admission.identitySubjectKind(),
            admission.identitySubjectKey());
        if (current == null
            || !current.callerRef().equals(admission.callerRef())
            || current.revision() != admission.identityBindingRevision()) {
            throw new ChannelContractException(ChannelErrorCode.IDENTITY_UNBOUND,
                "identity binding changed while the operation was being accepted");
        }
    }

    // ---- 本地操作落库 ----------------------------------------------------------------

    private ChannelResponse local(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                  IngressRequest request, String scopeRef, ChannelOperation operation,
                                  Supplier<OperationResult> work) {
        String flowId = Ids.next("flow");
        String operationRef = Ids.next("op");
        String packetId = Ids.next("cmd");
        RequestFingerprint fingerprint = fingerprint(entry, admission, request);
        return db.tx(connection -> {
            requireBindingCurrent(entry, admission);
            ChannelResponse recorded = replayIfRecorded(fingerprint, "Request content changed");
            if (recorded != null) {
                return recorded;
            }
            OperationResult result = work.get();
            CommandType type = CommandType.ofOperation(operation);
            CommandPayload payload = localPayload(operation, scopeRef);
            PacketContext context = new PacketContext(entry.tenantRef(), entry.workspaceRef(),
                operation instanceof ChannelOperation.SessionSelect select?select.targetRef():null, operationRef, null);
            CommandPacket packet = new CommandPacket("1", packetId, type, clock.instant(),
                Correlation.of(flowId), context, new Producer(Layer.L2, settings.componentRef()),
                Actor.of(admission.callerRef()), payload);
            var projection = new ChannelResponse.Completed(request.requestId(), result);
            saveInbox(entry, admission, fingerprint, packet, projection, 0);
            return projection;
        });
    }

    private CommandPayload localPayload(ChannelOperation operation, String scopeRef) {
        return switch (operation) {
            case ChannelOperation.SessionSelect select -> new CommandPayload.SessionSelect(
                scopeRef == null ? "" : scopeRef, select.expectedBindingRevision());
            case ChannelOperation.SessionList list -> new CommandPayload.SessionList(list.agentRef(), list.page(),list.sessionWorkspaceRef());
            case ChannelOperation.SelectionGet ignored -> new CommandPayload.SelectionGet();
            case ChannelOperation.WorkspaceList ignored -> new CommandPayload.WorkspaceList();
            case ChannelOperation.WorkspaceSelect select -> new CommandPayload.WorkspaceSelect(scopeRef,select.sessionWorkspaceRef(),select.expectedBindingRevision());
            case ChannelOperation.CommandHelp ignored -> new CommandPayload.CommandHelp();
            case ChannelOperation.LocaleSet set -> new CommandPayload.LocaleSet(set.locale());
            default -> throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,
                "operation is not executed locally: " + operation.type());
        };
    }

    // ---- 后端操作 --------------------------------------------------------------------

    private ChannelResponse backend(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                    IngressRequest request, String scopeRef, String replyTarget,
                                     DirectoryRepository.ScopeRow scope, ChannelOperation operation,
                                     ChannelLocale locale) {
        String tenant = entry.tenantRef();
        String workspace = entry.workspaceRef();
        CommandType type = CommandType.ofOperation(operation);
        String flowId = Ids.next("flow");
        String causationId = null;
        String targetRef = null;
        String taskRef = null;
        CommandPayload payload;
        Long selectionRevision=null;

        switch (operation) {
            case ChannelOperation.InputSubmit submit -> {
                var currentSelection=directory.binding(tenant,workspace,scopeRef);
                selectionRevision=submit.expectedBindingRevision()!=null?submit.expectedBindingRevision():currentSelection==null?null:currentSelection.revision();
                targetRef = submit.targetRef() != null ? submit.targetRef()
                    : boundTarget(tenant, workspace, scopeRef);
                if (targetRef == null) {
                    if (scopeRef != null && requireScope(tenant, workspace, scopeRef).shared())
                        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                            ChannelMessages.groupNavigationUnsupported(locale));
                    boolean hasWorkspace = currentSelection != null && currentSelection.sessionWorkspaceRef() != null;
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        ChannelMessages.noSessionSelected(locale, hasWorkspace));
                }
                String principal = admission.callerRef();
                if (scope == null || !scope.shared()) {
                    if (welinkGroups.isGroupSession(targetRef)) {
                        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                            "Ordinary input to a WeLink group session must come from that group");
                    }
                } else {
                    welinkGroups.requireGroupSession(entry, scope, targetRef);
                }
                if (isWelinkGroup(entry, scope)) {
                    if (dispatcher.groupReadiness(entry, principal, targetRef) == com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness.OFFLINE) {
                        throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                            ChannelMessages.coworkHostOffline(locale));
                    }
                } else {
                    grants.refreshOwnershipIfDue(tenant, workspace, principal, List.of(targetRef));
                    requireTarget(tenant, workspace, admission.entryRef(), targetRef, principal, "input.submit", locale);
                    requireTarget(tenant, workspace, admission.entryRef(), targetRef, principal, "target.read", locale);
                }
                requireBoundCaller(admission.callerRef());
                DirectoryRepository.DestinationRow destination = requireDestination(tenant, workspace,
                    replyTarget, entry.entryRef());
                if ("SHARED".equals(destination.audience()) && !isGroupChatAllowed(entry)) {
                    throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                        "shared delivery is not supported");
                }
                ChannelMessage message = new ChannelMessage(Ids.next("msg"), submit.content(),
                    submit.replyToMessageRef());
                validateReferences(message);
                payload = new CommandPayload.InputSubmit(message, submit.interpretation());
            }
            case ChannelOperation.SessionList list ->
                payload = new CommandPayload.SessionList(list.agentRef(), list.page());
            case ChannelOperation.SessionGet get -> {
                targetRef = get.targetRef();
                grants.refreshOwnershipIfDue(tenant, workspace, admission.callerRef(), List.of(targetRef));
                requireTarget(tenant, workspace, admission.entryRef(), targetRef, admission.callerRef(), "target.read", locale);
                payload = new CommandPayload.SessionGet();
            }
            case ChannelOperation.SessionResume resume -> {
                targetRef = resume.targetRef();
                String principal = admission.callerRef();
                grants.refreshOwnershipIfDue(tenant, workspace, principal, List.of(targetRef));
                requireTarget(tenant,workspace,admission.entryRef(),targetRef,principal,"target.read", locale);
                requireTarget(tenant,workspace,admission.entryRef(),targetRef,principal,"input.submit", locale);
                payload = new CommandPayload.SessionResume();
            }
            case ChannelOperation.TaskGet get -> {
                RequestRepository.TaskRow task = requireTask(tenant, workspace, get.taskRef());
                taskRef = task.taskRef();
                targetRef = task.targetRef();
                flowId = task.flowId();
                payload = new CommandPayload.TaskGet();
            }
            case ChannelOperation.TaskCancel cancel -> {
                RequestRepository.TaskRow task = requireTask(tenant, workspace, cancel.taskRef());
                if (task.status().terminal()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "task is already finished");
                }
                taskRef = task.taskRef();
                targetRef = task.targetRef();
                flowId = task.flowId();
                payload = new CommandPayload.TaskCancel(cancel.reason());
            }
            case ChannelOperation.InteractionRespond respond -> {
                RequestRepository.InteractionRow interaction = requireInteraction(tenant, workspace, respond);
                welinkGroups.requireGroupSession(entry, scope, interaction.targetRef());
                if (isWelinkGroup(entry, scope) && !scope.scopeRef().equals(interaction.scopeRef())) {
                    throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The interaction belongs to another scope");
                }
                if (isWelinkGroup(entry, scope) && interaction.expiresAt() != null && !interaction.expiresAt().isAfter(clock.instant())) {
                    throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE, "The interaction expired");
                }
                validateInteractionResponse(interaction, respond.payload());
                // 领取（CAS）在受理事务内完成，这里只做校验，避免领取与受理分离。
                flowId = interaction.flowId();
                causationId = interaction.originPacketId();
                targetRef = interaction.targetRef();
                taskRef = interaction.taskRef();
                payload = new CommandPayload.InteractionRespond(respond.payload());
            }
            default -> throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,
                "operation is not executed through the backend: " + operation.type());
        }

        String operationRef = Ids.next("op");
        String packetId = Ids.next("cmd");
        PacketContext context = new PacketContext(tenant, workspace, targetRef, operationRef, taskRef);
        Correlation correlation = causationId == null ? Correlation.of(flowId)
            : new Correlation(flowId, causationId);
        CommandPacket packet = new CommandPacket("1", packetId, type, clock.instant(), correlation, context,
            new Producer(Layer.L2, settings.componentRef()), Actor.of(admission.callerRef()), payload);

        boolean write = isWrite(type);
        ChannelResponse replay = acceptForDispatch(entry, admission, request, packet, write ? scopeRef : admission.scopeRef(),
            replyTarget, selectionRevision, write ? 0 : 1);
        if (replay != null) {
            return replay;
        }
        if (write) {
            dispatcher.schedule(operationRef);
            return new ChannelResponse.Accepted(request.requestId(), operationRef, null);
        }
        return dispatcher.dispatchQuery(entry, admission.callerRef(), packet, request.requestId());
    }

    private boolean isWrite(CommandType type) {
        return type == CommandType.INPUT_SUBMIT || type == CommandType.SESSION_RESUME || type == CommandType.TASK_CANCEL
            || type == CommandType.INTERACTION_RESPOND;
    }

    private ChannelResponse acceptForDispatch(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                   IngressRequest request, CommandPacket packet,
                                   String scopeRef, String replyTarget, Long selectionRevision,
                                   int dispatchAttempts) {
        String operationRef = packet.context().operationRef();
        RequestFingerprint fingerprint = fingerprint(entry, admission, request);
        return db.tx(connection -> {
            // 受理事务内再次复验原绑定：与重绑屏障竞争时只有一个可核验先后顺序（SM07 §9.3）。
            requireBindingCurrent(entry, admission);
            var scope = scopeRef == null ? null : directory.scope(entry.tenantRef(), entry.workspaceRef(), scopeRef);
            requireWelinkGroupAction(entry, admission, scope, request.operation());
            boolean group = isWelinkGroup(entry, scope);
            if (group && !requests.trySaveInbox(inboxRow(entry, admission, fingerprint, packet, null, dispatchAttempts))) {
                return replayIfRecorded(fingerprint, "requestId was already accepted with different content");
            }
            if (packet.type()==CommandType.INPUT_SUBMIT && request.operation() instanceof ChannelOperation.InputSubmit input) {
                var binding=directory.binding(entry.tenantRef(),entry.workspaceRef(),scopeRef);
                ChannelLocale locale = locales.get(admission.callerRef());
                // Explicit legacy writes remain supported only before a scope uses navigation.
                // Normal adapters always provide the revision. Resolution and acceptance compete with CAS.
                if(selectionRevision!=null) {
                    if(binding==null || binding.revision()!=selectionRevision
                        || !java.util.Objects.equals(binding.targetRef(),packet.context().targetRef())) throw NavigationService.conflict(locale);
                } else if(input.targetRef()==null || binding!=null) {
                    if(binding==null || !java.util.Objects.equals(binding.targetRef(),packet.context().targetRef()))throw NavigationService.conflict(locale);
                }
            }
            if (group) {
                welinkGroups.capture(entry, scope, admission, operationRef, packet.context().targetRef(),
                    groupAction(request.operation()), settings.pendingDispatchTtl());
                requests.linkWelinkRun(admission.admissionRef(), operationRef);
            } else {
                grants.capture(packet, admission.entryRef());
                saveInbox(entry, admission, fingerprint, packet, null, dispatchAttempts);
            }
            if (packet.payload() instanceof CommandPayload.InputSubmit) {
                DirectoryRepository.DestinationRow destination = requireDestination(entry.tenantRef(),
                    entry.workspaceRef(), replyTarget, entry.entryRef());
                requests.saveReplyRelation(new RequestRepository.ReplyRelation(Ids.next("rel"), packet.correlation().flowId(),
                    operationRef, entry.tenantRef(), entry.workspaceRef(), entry.entryRef(),
                    destination.destinationRef(), destination.destinationRevision(), admission.callerRef(),
                    scopeRef, scope != null && scope.shared(), "INPUT_SUBMIT", "ACTIVE"));
            }
            if (packet.payload() instanceof CommandPayload.InteractionRespond respond) {
                // 领取事项与受理写入同一个本地事务：避免“已领取但未受理”的悬挂状态（INV-59、INV-62）。
                if (!requests.claimInteraction(respond.payload().interactionRef(),
                    respond.payload().expectedRevision())) {
                    throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                        "interaction is already being handled or has been resolved");
                }
                requests.closeActions(respond.payload().interactionRef());
                requests.saveResponse(new RequestRepository.ResponseRow(Ids.next("resp"),
                    respond.payload().interactionRef(), operationRef, admission.callerRef(),
                    respond.payload().expectedRevision(),
                    Json.write(ContentJson.encode(respond.payload().response())), "SUBMITTING"));
            }
            return null;
        });
    }

    private void saveInbox(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                           RequestFingerprint fingerprint, CommandPacket packet,
                           ChannelResponse.Completed completion, int dispatchAttempts) {
        requests.saveInbox(inboxRow(entry, admission, fingerprint, packet, completion, dispatchAttempts));
    }

    private RequestRepository.InboxRow inboxRow(EntryConfig entry, DirectoryRepository.AdmissionRow admission,
                                                 RequestFingerprint fingerprint, CommandPacket packet,
                                                 ChannelResponse.Completed completion, int dispatchAttempts) {
        return new RequestRepository.InboxRow(fingerprint.dedupeKey(), entry.tenantRef(),
            entry.workspaceRef(), entry.entryRef(), entry.accountBindingEpoch(), admission.callerRef(),
            fingerprint.requestId(), fingerprint.digest(), packet.packetId(), packet.context().operationRef(),
            packet.correlation().flowId(), packet.type().name(), Json.write(PacketJson.enc(packet)),
            completion == null ? RequestRepository.OperationStatus.PENDING_DISPATCH : RequestRepository.OperationStatus.LOCAL_DONE,
            completion == null ? null : Json.write(PacketJson.enc(completion)), dispatchAttempts,
            null, clock.instant(), admission.identitySubjectKind(),
            admission.identitySubjectKey(), admission.identityBindingRevision());
    }

    private String boundTarget(String tenant, String workspace, String scopeRef) {
        if (scopeRef == null) {
            return null;
        }
        DirectoryRepository.BindingRow binding = directory.binding(tenant, workspace, scopeRef);
        return binding == null ? null : binding.targetRef();
    }

    private DirectoryRepository.DestinationRow requireDestination(String tenant, String workspace,
                                                                  String destinationRef, String entryRef) {
        if (destinationRef == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "no reply destination for this request");
        }
        DirectoryRepository.DestinationRow destination = directory.destination(destinationRef);
        if (destination == null || !destination.tenantRef().equals(tenant)
            || !destination.workspaceRef().equals(workspace)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "reply destination is not available");
        }
        if (!destination.entryRef().equals(entryRef)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "reply destination belongs to another entry");
        }
        return destination;
    }

    private RequestRepository.TaskRow requireTask(String tenant, String workspace, String taskRef) {
        RequestRepository.TaskRow task = requests.task(taskRef);
        if (task == null || !task.tenantRef().equals(tenant) || !task.workspaceRef().equals(workspace)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "unknown task");
        }
        return task;
    }

    private RequestRepository.InteractionRow requireInteraction(String tenant, String workspace,
                                                                ChannelOperation.InteractionRespond respond) {
        RequestRepository.InteractionRow interaction = requests.interaction(
            respond.payload().interactionRef());
        if (interaction == null || !interaction.tenantRef().equals(tenant)
            || !interaction.workspaceRef().equals(workspace)) {
            throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE, "unknown interaction");
        }
        if (!"PENDING".equals(interaction.status())) {
            throw new ChannelContractException(ChannelErrorCode.INTERACTION_STALE,
                "interaction is already being handled or has been resolved");
        }
        return interaction;
    }

    private void validateReferences(ChannelMessage message) {
        for (ContentPart part : message.content()) {
            if (part instanceof ContentPart.MessageReference reference
                && requests.message(reference.messageRef()) == null) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    "referenced message is not available: " + reference.messageRef());
            }
        }
        if (message.replyToMessageRef() != null && requests.message(message.replyToMessageRef()) == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "replyToMessageRef is not available");
        }
    }

    /** 整组答案与提示的一致性校验（INV-59、INV-60）。 */
    private void validateInteractionResponse(RequestRepository.InteractionRow interaction,
                                             InteractionRespondPayload payload) {
        InteractionPrompt prompt = ContentJson.decodePrompt(Json.read(interaction.promptJson()));
        InteractionResponse response = payload.response();
        String kind = response.kind();
        boolean allowed = prompt.allowedResponses().stream()
            .anyMatch(value -> value.wire().equals(kind));
        if (!allowed) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "response kind is not allowed for this interaction: " + kind);
        }
        switch (response) {
            case InteractionResponse.Approve approve -> {
                if (approve.modifiedArguments() != null
                    && (!(prompt instanceof InteractionPrompt.Approval approval)
                    || approval.operation() == null || !approval.operation().editable())) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "this approval does not accept modified arguments");
                }
            }
            case InteractionResponse.Reject ignored -> {
                // 拒绝可不带原因；资格仍按事项与实际响应人校验（INV-05）。
            }
            case InteractionResponse.Answer answer -> {
                if (!(prompt instanceof InteractionPrompt.Questions questions)) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "this interaction does not accept answers");
                }
                Set<String> answered = new HashSet<>();
                for (QuestionAnswer item : answer.answers()) {
                    QuestionItem question = questions.questions().stream()
                        .filter(candidate -> candidate.questionId().equals(item.questionId()))
                        .findFirst()
                        .orElseThrow(() -> new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                            "unknown questionId: " + item.questionId()));
                    answered.add(question.questionId());
                    validateAnswer(question, item);
                }
                for (QuestionItem question : questions.questions()) {
                    if (question.required() && !answered.contains(question.questionId())) {
                        throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                            "required question is unanswered: " + question.questionId());
                    }
                }
            }
        }
    }

    private void validateAnswer(QuestionItem question, QuestionAnswer answer) {
        switch (answer) {
            case QuestionAnswer.TextAnswer ignored -> {
                if (question.input().choice()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "text answer is not accepted for a choice question");
                }
            }
            case QuestionAnswer.ChoiceAnswer choice -> {
                if (!(question.input() instanceof QuestionItem.Input.ChoiceInput input)) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "choice answer is not accepted for a text question");
                }
                if (choice.otherText() != null && !input.allowOther()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                        "otherText is not allowed for this question");
                }
                Set<String> optionIds = new HashSet<>();
                for (QuestionItem.ChoiceOption option : input.options()) {
                    optionIds.add(option.optionId());
                }
                for (String optionId : choice.optionIds()) {
                    if (!optionIds.contains(optionId)) {
                        throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                            "unknown optionId: " + optionId);
                    }
                }
                if (!input.multiple()) {
                    int selected = choice.optionIds().size() + (choice.otherText() == null ? 0 : 1);
                    if (selected != 1) {
                        throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                            "single-choice question accepts exactly one selection");
                    }
                }
            }
        }
    }

    /**
     * 会话列表由 L2 的已同步目标视图回答：保证 /list 展示的顺序与 /use 序号解析使用同一来源，
     * 避免用户按列表选择却落到另一个目标（INV-15）。所有页面按当前主体的有效 target.read 权限过滤。
     */
    private OperationResult sessionListResult(ChannelOperation.SessionList list, EntryConfig entry, String scope, String caller,
            List<com.netlivecowork.channel.contract.SessionSummary> metadata) {
        var rows=navigation.authorized(entry,caller,metadata);
        String filter=list.sessionWorkspaceRef();
        if(filter==null) {
            var selected=directory.binding(entry.tenantRef(),entry.workspaceRef(),scope);
            filter=selected==null?null:selected.sessionWorkspaceRef();
        }
        final String workspaceFilter=filter;
        rows=rows.stream().filter(s->(workspaceFilter==null || s.workspace()!=null && workspaceFilter.equals(s.workspace().sessionWorkspaceRef()))
            && (list.agentRef()==null || list.agentRef().equals(s.agentRef()))).toList();
        String signature=Digests.sha256(String.valueOf(scope)+"|"+filter+"|"+list.agentRef()+"|"+rows.stream().map(s->s.targetRef()).toList());
        int offset=0;
        if(list.page().cursor()!=null) {
            String[] parts=list.page().cursor().split(":",2);
            if(parts.length!=2 || !signature.equals(parts[0]))throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Session listing changed; reload the first page");
            offset=cursorOffset(parts[1]);
        }
        int limit=list.page().effectiveLimit();
        var items=rows.subList(Math.min(offset,rows.size()),Math.min(rows.size(),offset+limit));
        navigation.remember(scope,"session",items.stream().map(s->s.targetRef()).toList());
        return new OperationResult.SessionList(items,offset+limit<rows.size()?signature+":"+(offset+limit):null);
    }

    private int cursorOffset(String cursor) {
        if (cursor == null) {
            return 0;
        }
        try {
            int offset = Integer.parseInt(cursor);
            if (offset < 0) {
                throw new NumberFormatException("negative");
            }
            return offset;
        } catch (NumberFormatException e) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "invalid page cursor for this listing");
        }
    }
}
