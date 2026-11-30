package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The configured user's ownership and exposure policy define the visible session list. */
class ConfiguredSessionVisibilityTest {
    private TestModule fixture(int count) {
        var t = new TestModule(false); t.createEntry(); t.module.management().syncTargets();
        for (int i = 1; i <= count; i++) {
            String target = "target-" + i;
            if (i > 1) {
                t.module.directory().upsertTarget(new DirectoryRepository.TargetRow(target, TestModule.TENANT,
                    TestModule.WORKSPACE, null, String.format("Session %03d", i), List.of(), TargetSummary.Availability.ONLINE, null, 1));
            }
            t.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_valid_until=? WHERE target_ref=?",
                t.clock.instant().plusSeconds(604800).toString(), target);
        }
        for (String user : List.of("alice", "bob", "stranger"))
            t.module.directory().bindIdentity(TestModule.ENTRY, 1, "USER", user, user);
        return t;
    }
    private void own(TestModule t, String user, String target) {
        t.module.directory().setTargetOwner(target, user);
        t.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_valid_until=? WHERE target_ref=?",
            t.clock.instant().plusSeconds(604800).toString(), target);
    }
    private ChannelResponse submit(TestModule t, String user, ChannelOperation operation) {
        String id = java.util.UUID.randomUUID().toString();
        var ingress = t.module.ingress(TestModule.ENTRY);
        var verified = new VerifiedIngress(id,"acct-1",new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER,user),
            new VerifiedIngress.ExternalScope("web",user),new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.PERSONAL,user,Json.obj().put("conversation",user)),id,null);
        var resolved = ingress.resolve(verified).toCompletableFuture().join();
        return ingress.submit(resolved.admissionRef(),new IngressRequest("1",id,resolved.identity(),resolved.routing(),operation)).toCompletableFuture().join();
    }
    private OperationResult.SessionList list(TestModule t, String user, String cursor, int limit) {
        return assertInstanceOf(OperationResult.SessionList.class, assertInstanceOf(ChannelResponse.Completed.class,
            submit(t,user,new ChannelOperation.SessionList(null,new PageRequest(cursor,limit)))).result());
    }
    @Test void differentUsersSeeExactlyTheirOwnedSessionsAndCannotSelectHiddenOnes() {
        var t = fixture(3); own(t,"alice","target-1"); own(t,"alice","target-2"); own(t,"bob","target-3");
        assertEquals(2,list(t,"alice",null,20).items().size());
        assertEquals(List.of("target-3"),list(t,"bob",null,20).items().stream().map(SessionSummary::targetRef).toList());
        assertTrue(list(t,"stranger",null,20).items().isEmpty());
        assertInstanceOf(ChannelResponse.Rejected.class,submit(t,"alice",new ChannelOperation.SessionSelect("target-3",0)));
    }
    @Test void revocationRemovesTheSessionOnTheNextListRequest() {
        var t = fixture(2); own(t,"alice","target-1"); own(t,"alice","target-2");
        assertEquals(2,list(t,"alice",null,20).items().size());
        t.db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
            VALUES('ACCESS',?,?,'',1,'[]',?,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET num_val=excluded.num_val,payload=excluded.payload
            """, TestModule.TENANT + "\u0000" + TestModule.WORKSPACE, "alice", "[\"target-2\"]");
        assertEquals(List.of("target-2"),list(t,"alice",null,20).items().stream().map(SessionSummary::targetRef).toList());
    }
    @Test void pagesContainEveryAuthorizedSessionAndExcludeUnconfiguredOnes() {
        var t = fixture(25); for(int i=1;i<=24;i++)own(t,"alice","target-"+i);
        var first=list(t,"alice",null,20); var second=list(t,"alice",first.nextCursor(),20);
        assertEquals(20,first.items().size()); assertEquals(4,second.items().size()); assertNull(second.nextCursor());
        var ids=new java.util.HashSet<>(first.items().stream().map(SessionSummary::targetRef).toList());
        second.items().forEach(s->assertTrue(ids.add(s.targetRef()))); assertEquals(24,ids.size()); assertFalse(ids.contains("target-25"));
    }
    @Test void managedEntryFiltersOutSessionsDeniedByEntryPermissionsInsteadOfFailing() {
        var t = fixture(2); own(t,"alice","target-1"); own(t,"alice","target-2");
        String permRef = "ep-0123456789abcdef0123456789abcdef";
        t.db.update("UPDATE l2_entries SET channel_policy_ref=? WHERE entry_ref=?",
            "host/svc-1/" + permRef, TestModule.ENTRY);
        t.db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
            VALUES('ACCESS',?,?,'',1,'[]',?,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET num_val=excluded.num_val,payload=excluded.payload
            """, TestModule.TENANT + "\u0000" + TestModule.WORKSPACE, "alice", "[\"target-1\",\"target-2\"]");

        // No sessions granted to the managed entry -> empty list, no PERMISSION_DENIED crash
        t.backend.entryPermissionHandler = (svc, perm, action, body) -> {
            assertEquals("snapshot", action);
            var snap = Json.obj().put("permissionRef", perm).put("generation", 1);
            snap.set("targets", Json.obj());
            snap.set("workspaces", Json.arr());
            snap.set("channelGenerations", Json.obj());
            return snap;
        };
        assertTrue(list(t,"alice",null,20).items().isEmpty());

        // Only target-2 granted to the managed entry -> filters out target-1 cleanly
        t.backend.entryPermissionHandler = (svc, perm, action, body) -> {
            assertEquals("snapshot", action);
            var snap = Json.obj().put("permissionRef", perm).put("generation", 1);
            snap.set("targets", Json.obj().put("target-2", 0));
            snap.set("workspaces", Json.arr());
            snap.set("channelGenerations", Json.obj().put("target-2", 0));
            return snap;
        };
        assertEquals(List.of("target-2"),
            list(t,"alice",null,20).items().stream().map(SessionSummary::targetRef).toList());
        assertInstanceOf(ChannelResponse.Rejected.class,
            submit(t,"alice",new ChannelOperation.SessionSelect("target-1",0)));
    }
}
