package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.AdapterCapabilities.HistoryAccess;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.*;
import com.netlivecowork.channel.infra.*;
import com.netlivecowork.channel.l2.store.RequestRepository;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

/** A pull query, never an event subscription or a platform delivery. */
final class SessionHistoryService {
    private final Db db; private final Clock clock; private final AdapterCatalog catalog;
    private final BackendAccessPort backend; private final GrantService grants; private final RequestRepository messages;
    SessionHistoryService(Db db, Clock clock, AdapterCatalog catalog, BackendAccessPort backend,
                          GrantService grants, RequestRepository messages) {
        this.db=db;this.clock=clock;this.catalog=catalog;this.backend=backend;this.grants=grants;this.messages=messages;
    }
    record Cursor(String entry, long epoch, String principal, String target, String basis,
                  String backendCursor, Instant expiry) {}
    private void requireFull(EntryConfig entry) {
        if (!entry.enabled() || AdapterQueryPolicy.access(catalog,entry)!=HistoryAccess.FULL)
            throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,
                "This adapter does not expose conversation history; use the session summary query");
    }
    SessionHistory.Page query(EntryConfig entry, TrustedCall call, SessionHistory.Request request, Runnable guard) {
        return grants.withEntryPermissions(entry.entryRef(), false, () -> queryScoped(entry, call, request, guard));
    }

    private SessionHistory.Page queryScoped(EntryConfig entry, TrustedCall call, SessionHistory.Request request, Runnable guard) {
        requireFull(entry);guard.run();
        grants.refreshOwnershipIfDue(entry.tenantRef(), entry.workspaceRef(), call.principalRef(),
            java.util.List.of(request.targetRef()));
        String basis;String backendCursor=null;Instant expiry;
        if(request.page().cursor()==null) {
            basis=Ids.next("hread");expiry=clock.instant().plusSeconds(1800);
            db.tx(c->{grants.captureHistory(basis,call,request.targetRef());return null;});
        } else {
            Cursor c=db.queryOne("SELECT payload, expires_at FROM l2_kv_store WHERE kind='HIST_CUR' AND k1=? AND k2='' AND k3=''", r->{
                var n = Json.read(r.getString("payload"));
                return new Cursor(n.path("entry").asText(), n.path("epoch").asLong(), n.path("principal").asText(),
                    n.path("target").asText(), n.path("basis").asText(), n.path("cursor").asText(),
                    Instant.parse(r.getString("expires_at")));
            }, request.page().cursor());
            if(c==null || !c.entry().equals(entry.entryRef()) || c.epoch()!=entry.accountBindingEpoch()
                || !c.principal().equals(call.principalRef()) || !c.target().equals(request.targetRef())
                || !c.expiry().isAfter(clock.instant()))
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"History cursor is invalid for this identity or session; reload history");
            basis=c.basis();backendCursor=c.backendCursor();expiry=c.expiry();
        }
        requireCurrent(basis);
        SessionHistory.BackendPage page;
        try {
            page=backend.queryHistory(call,request.targetRef(),PageRequest.of(backendCursor,request.page().effectiveLimit()))
                .toCompletableFuture().get(15,TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException e) {
            if(e.getCause() instanceof ChannelContractException contract)throw contract;
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"History query failed; please retry");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"History query interrupted");
        } catch (java.util.concurrent.TimeoutException e) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"History query timed out; please retry");
        }
        if(page.items().size()>request.page().effectiveLimit())throw new ChannelContractException(
            ChannelErrorCode.UNAVAILABLE,"Backend exceeded the requested history page limit");
        guard.run();requireFull(entry);
        String originalBasis=basis;Instant originalExpiry=expiry;
        return grants.withEntryPermissions(entry.entryRef(), true, () -> db.tx(c->{
            guard.run();requireCurrent(originalBasis);
            var items=new ArrayList<SessionHistory.Message>();
            for(var item:page.items()) {
                String ref=messages.ensureMessage(request.targetRef(),"history",item.backendMessageId(),null,
                    Json.write(Json.arr().add(Json.obj().put("type","text").put("partId","text").put("text",item.text()))));
                items.add(new SessionHistory.Message(ref,item.role(),item.text(),item.unsupportedContent(),item.createdAt(),item.sources()));
            }
            String next=null;
            if(page.nextCursor()!=null) {
                next=Ids.next("hcursor");
                String payload = Json.write(Json.obj().put("entry", entry.entryRef()).put("epoch", entry.accountBindingEpoch())
                    .put("principal", call.principalRef()).put("target", request.targetRef())
                    .put("basis", originalBasis).put("cursor", page.nextCursor()));
                db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('HIST_CUR',?,'','',0,NULL,?,?)",
                    next, payload, originalExpiry.toString());
            }
            return new SessionHistory.Page(request.targetRef(),items,next);
        }));
    }
    private void requireCurrent(String basis) {
        if(!grants.current(basis))throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
            "Original history authorization is no longer valid");
    }
}
