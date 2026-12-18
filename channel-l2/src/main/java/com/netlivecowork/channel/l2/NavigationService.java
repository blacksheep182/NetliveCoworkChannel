package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.*;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.util.*;

/** L2 owns selections. Backend reads precede the short CAS/acceptance transaction. */
final class NavigationService {
    private final Db db; private final DirectoryRepository directory;
    private final GrantService grants; private final BackendDispatcher dispatcher;
    NavigationService(Db db, DirectoryRepository directory, GrantService grants, BackendDispatcher dispatcher) {
        this.db=db;this.directory=directory;this.grants=grants;this.dispatcher=dispatcher;
    }
    private String workspaceKey(String tenant, String deployment, String principal) {
        return db.storageKey(tenant + "\u0000" + deployment + "\u0000" + principal);
    }
    List<SessionSummary> read(EntryConfig entry, String caller, String target) {
        List<SessionWorkspace> allowed;
        ChannelContractException wsError = null;
        try {
            List<SessionWorkspace> fetched = dispatcher.creationWorkspaces(entry, caller);
            allowed = fetched;
            String key = workspaceKey(entry.tenantRef(), entry.workspaceRef(), caller);
            db.tx(c->{db.update("DELETE FROM l2_kv_store WHERE kind='NAV_WS' AND k1=?", key);
                for(var w:fetched)db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('NAV_WS',?,?,'',0,?,?,NULL)",key,w.sessionWorkspaceRef(),w.location(),w.label());return null;});
        } catch (ChannelContractException error) {
            if (target != null) throw error;
            wsError = error;
            allowed = List.of();
        }
        if (target != null) {
            grants.refreshOwnershipIfDue(entry.tenantRef(), entry.workspaceRef(), caller, List.of(target));
        } else {
            grants.refreshPersonalTargetsIfDue(entry.tenantRef(), entry.workspaceRef(), entry.entryRef(), caller);
        }
        var result=new ArrayList<SessionSummary>();
        int attemptedTargets = 0;
        ChannelContractException targetError = null;
        for(var row:directory.targets(entry.tenantRef(),entry.workspaceRef())) {
            if (target!=null&&!target.equals(row.targetRef())) continue;
            if (!grants.canAct(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller,row.targetRef(),"target.read")) continue;
            attemptedTargets++;
            try {
                var item=dispatcher.readSession(entry,caller,row.targetRef());
                rememberSource(item);
                result.add(item);
            } catch (ChannelContractException error) {
                if (target != null || (error.code() != ChannelErrorCode.UNAVAILABLE && error.code() != ChannelErrorCode.AUTH_REQUIRED)) {
                    throw error;
                }
                targetError = error;
            }
        }
        if (result.isEmpty() && allowed.isEmpty()) {
            if (targetError != null && attemptedTargets > 0) throw targetError;
            if (wsError != null) throw wsError;
        }
        return List.copyOf(result);
    }
    void ensureSource(EntryConfig entry, String caller, String target) {
        if (db.queryOne("SELECT k1 FROM l2_kv_store WHERE kind='NAV_CAT' AND k1=? AND k2='' AND k3=''", r -> r.getString(1), target) == null)
            rememberSource(dispatcher.readSession(entry, caller, target));
    }
    private void rememberSource(SessionSummary item) {
        db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('NAV_CAT',?,'','',0,?,?,NULL) ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET meta=excluded.meta,payload=excluded.payload",
            item.targetRef(),item.workspace()==null?null:item.workspace().sessionWorkspaceRef(),Json.write(PacketJson.enc(item)));
    }
    List<SessionSummary> authorized(EntryConfig entry,String caller,List<SessionSummary> items) {
        return items.stream().filter(s->grants.canAct(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller,s.targetRef(),"target.read")).toList();
    }
    Set<String> visibleWorkspaces(String tenant,String workspace,String entryRef,String caller) {
        var result=new HashSet<String>();
        for(var target:directory.targets(tenant,workspace)) if(grants.canAct(tenant,workspace,entryRef,caller,target.targetRef(),"target.read")) {
            String ref=db.queryOne("SELECT meta FROM l2_kv_store WHERE kind='NAV_CAT' AND k1=? AND k2='' AND k3=''",r->r.getString(1),target.targetRef());
            if(ref!=null)result.add(ref);
        }
        result.addAll(creationWorkspaces(tenant,workspace,entryRef,caller).stream().map(SessionWorkspace::sessionWorkspaceRef).toList());
        return result;
    }
    private List<SessionWorkspace> creationWorkspaces(String tenant,String workspace,String entryRef,String caller) {
        return db.query("SELECT k2,payload,meta FROM l2_kv_store WHERE kind='NAV_WS' AND k1=?",r->new SessionWorkspace(r.getString(1),r.getString(2),true,r.getString(3)),workspaceKey(tenant,workspace,caller)).stream()
            .filter(w -> grants.canCreateInWorkspace(entryRef, w.sessionWorkspaceRef())).toList();
    }
    NavigationSelection selection(EntryConfig entry,String scope,String caller,List<SessionSummary> items) {
        var current=directory.binding(entry.tenantRef(),entry.workspaceRef(),scope);
        if(current==null)return new NavigationSelection(scope,null,null,0);
        String workspace=current.sessionWorkspaceRef(),target=current.targetRef();
        if(workspace==null && target!=null) {
            var original=items.stream().filter(s->target.equals(s.targetRef())).findFirst().orElse(null);
            if(original!=null && original.workspace()!=null) {
                directory.compareAndSetSelection(entry.tenantRef(),entry.workspaceRef(),scope,original.workspace().sessionWorkspaceRef(),target,current.revision(),caller);
                return snapshot(entry,scope);
            }
        }
        if(workspace!=null && !visibleWorkspaces(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller).contains(workspace) && items.stream().noneMatch(s->s.workspace()!=null&&workspace.equals(s.workspace().sessionWorkspaceRef()))) {
            directory.compareAndSetSelection(entry.tenantRef(),entry.workspaceRef(),scope,null,null,current.revision(),caller);
        } else if(target!=null && items.stream().noneMatch(s->target.equals(s.targetRef()) && (workspace==null || s.workspace()!=null&&workspace.equals(s.workspace().sessionWorkspaceRef())))) {
            directory.compareAndSetSelection(entry.tenantRef(),entry.workspaceRef(),scope,workspace,null,current.revision(),caller);
        }
        return snapshot(entry,scope);
    }
    NavigationSelection snapshot(EntryConfig entry,String scope) {
        var b=directory.binding(entry.tenantRef(),entry.workspaceRef(),scope);
        return new NavigationSelection(scope,b==null?null:b.sessionWorkspaceRef(),b==null?null:b.targetRef(),b==null?0:b.revision());
    }
    /** Reads L2's current selection and live local grants; never enumerates backend sessions. */
    NavigationSelection current(EntryConfig entry,String scope,String caller) {
        var selected=snapshot(entry,scope);
        String workspace=selected.sessionWorkspaceRef(),target=selected.targetRef();
        if(workspace!=null&&!visibleWorkspaces(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller).contains(workspace)) {
            workspace=null;target=null;
        } else if(target!=null&&!grants.canAct(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller,target,"target.read")) {
            target=null;
        }
        if(!Objects.equals(workspace,selected.sessionWorkspaceRef())||!Objects.equals(target,selected.targetRef()))
            directory.compareAndSetSelection(entry.tenantRef(),entry.workspaceRef(),scope,workspace,target,selected.revision(),caller);
        return snapshot(entry,scope);
    }
    OperationResult.WorkspaceList list(EntryConfig entry,String scope,String caller,List<SessionSummary> input) {
        var items=authorized(entry,caller,input);
        if(items.stream().anyMatch(s->s.workspace()==null))throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,"Backend does not expose verified session workspaces");
        var merged=new HashMap<String,SessionWorkspace>();items.stream().map(SessionSummary::workspace).forEach(w->merged.put(w.sessionWorkspaceRef(),w));
        creationWorkspaces(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller).forEach(w->merged.put(w.sessionWorkspaceRef(),w));
        var workspaces=merged.values().stream().sorted(Comparator.comparing(SessionWorkspace::label).thenComparing(SessionWorkspace::sessionWorkspaceRef)).toList();
        remember(scope,"workspace",workspaces.stream().map(SessionWorkspace::sessionWorkspaceRef).toList());
        return new OperationResult.WorkspaceList(workspaces,selection(entry,scope,caller,items));
    }
    OperationResult.WorkspaceSelect select(EntryConfig entry,String scope,String caller,ChannelOperation.WorkspaceSelect op,List<SessionSummary> items, ChannelLocale locale) {
        if(!visibleWorkspaces(entry.tenantRef(),entry.workspaceRef(),entry.entryRef(),caller).contains(op.sessionWorkspaceRef()) && authorized(entry,caller,items).stream().noneMatch(s->s.workspace()!=null&&op.sessionWorkspaceRef().equals(s.workspace().sessionWorkspaceRef())))
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, ChannelMessages.workspaceNotAuthorized(locale));
        var current=snapshot(entry,scope);
        if(current.revision()!=op.expectedBindingRevision())throw conflict(locale);
        if(!op.sessionWorkspaceRef().equals(current.sessionWorkspaceRef())) {
            if(!directory.compareAndSetSelection(entry.tenantRef(),entry.workspaceRef(),scope,op.sessionWorkspaceRef(),null,op.expectedBindingRevision(),caller))throw conflict(locale);
        }
        return new OperationResult.WorkspaceSelect(snapshot(entry,scope));
    }
    void remember(String scope,String kind,List<String> refs) {
        if(scope!=null)db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('NAV_LIST',?,?,'',0,NULL,?,NULL) ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET payload=excluded.payload",scope,kind,Json.write(Json.mapper().valueToTree(refs)));
    }
    static ChannelContractException conflict() {return conflict(ChannelLocale.ZH);}
    static ChannelContractException conflict(ChannelLocale locale) {return new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT, ChannelMessages.selectionChanged(locale));}
}
