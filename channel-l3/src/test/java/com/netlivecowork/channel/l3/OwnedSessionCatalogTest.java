package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OwnedSessionCatalogTest {
    @TempDir Path temporary;
    private String catalog(String subject,String session,String next,long epoch) {
        return "{\"backend_id\":\"backend-1\",\"principal\":{\"subject_issuer\":\"w3\",\"subject\":\""+subject+"\"},\"items\":[{\"session_id\":\""+session+"\",\"resource_epoch\":"+epoch+",\"revision\":1,\"title\":\"真正的会话标题\",\"workspace_label\":\"真实工作空间\",\"status\":\"succeeded\"}]"+(next==null?"":",\"next_cursor\":\""+next+"\"")+"}";
    }
    private L3Module module(TestBackend backend,Db db) {
        var m=new L3Module(db,Clock.systemUTC(),TestFixtures.settings(),new TestFixtures.RecordingIntake(),ServiceCredentialResolver.NOOP,TestFixtures.identities());
        TestFixtures.seed(m,backend.baseUrl());return m;
    }
    private void fails(ChannelErrorCode code,Runnable action) {
        var e=assertThrows(java.util.concurrent.CompletionException.class,action::run);
        assertEquals(code,assertInstanceOf(ChannelContractException.class,e.getCause()).code());
    }
    @Test void authenticatesRealCatalogBeforeStagingLogicalTargetsAndRequiresSamePrincipalToRegister() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("user-1","new-real-session",null,1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            var view=m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join();
            assertEquals(1,view.candidates().size());var item=view.candidates().getFirst();
            assertEquals("真正的会话标题",item.summary().label());assertEquals("真实工作空间",item.workspaceLabel());
            assertNull(m.registry().target(item.summary().targetRef()),"discovery cannot auto-enroll before L2 freezes existing exposure");
            var foreign=new TrustedCall(TestFixtures.TENANT,TestFixtures.WORKSPACE,"entry-1","other",null,1,null);
            fails(ChannelErrorCode.AUTH_REQUIRED,()->m.access().registerCatalogTargets(foreign,view.authenticationRef()).toCompletableFuture().join());
            m.access().registerCatalogTargets(TestFixtures.call(),view.authenticationRef()).toCompletableFuture().join();
            assertEquals("new-real-session",m.registry().target(item.summary().targetRef()).sessionId());
            fails(ChannelErrorCode.AUTH_REQUIRED,()->m.access().registerCatalogTargets(TestFixtures.call(),view.authenticationRef()).toCompletableFuture().join());
        }
    }
    @Test void catalogCannotSubstituteAnotherAuthenticatedPrincipal() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("foreign","new",null,1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            fails(ChannelErrorCode.PERMISSION_DENIED,()->m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join());
            assertNull(m.registry().targetBySession(TestFixtures.SERVICE,"new"));
        }
    }
    @Test void catalogNeverSilentlyRebindsAnExistingSessionIncarnation() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("user-1",TestFixtures.SESSION,null,2)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            fails(ChannelErrorCode.BINDING_CONFLICT,()->m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join());
            assertEquals(1,m.registry().target(TestFixtures.TARGET).resourceEpoch());
        }
    }
    @Test void allPagesAreVerifiedAndRepeatedCursorCannotReturnAPartialCatalog() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("user-1",c.query()==null?"first":"second","repeat",1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            fails(ChannelErrorCode.UNAVAILABLE,()->m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join());
            assertNull(m.registry().targetBySession(TestFixtures.SERVICE,"first"));
        }
    }
    @Test void backendW3LogoutIsNotTreatedAsAnEmptySuccessfulConfiguration() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(401,"{}"));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            fails(ChannelErrorCode.AUTH_REQUIRED,()->m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join());
        }
    }
    @Test void desktopManagerUsesVerifiedActualSubjectWithoutEnrollingAnyTargets() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("user-1","new",null,1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            var manager=m.access().verifySessionManager(TestFixtures.SERVICE,"actual-desktop-proof").toCompletableFuture().join();
            assertEquals(TestFixtures.call().principalRef(),manager.principalRef());
            assertEquals("user-1",manager.subject());assertEquals("w3",manager.subjectIssuer());
            assertTrue(manager.validUntil().isAfter(java.time.Instant.now()));
            assertNull(m.registry().targetBySession(TestFixtures.SERVICE,"new"));
        }
    }
    @Test void desktopManagerRejectsMissingProofBeforeBackendRequest() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("user-1","new",null,1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            for(String proof:new String[]{null,""," "})fails(ChannelErrorCode.AUTH_REQUIRED,()->m.access().verifySessionManager(TestFixtures.SERVICE,proof).toCompletableFuture().join());
            assertEquals(0,backend.callCount());
        }
    }
    @Test void desktopManagerCannotUseAnotherSubjectOrLoggedOutProof() throws Exception {
        try(var backend=new TestBackend(c->TestBackend.Response.json(200,catalog("foreign","new",null,1)));var db=TestFixtures.db(temporary);var m=module(backend,db)) {
            fails(ChannelErrorCode.PERMISSION_DENIED,()->m.access().verifySessionManager(TestFixtures.SERVICE,"actual-proof").toCompletableFuture().join());
            backend.handler(c->TestBackend.Response.json(401,"{}"));
            fails(ChannelErrorCode.AUTH_REQUIRED,()->m.access().verifySessionManager(TestFixtures.SERVICE,"expired-proof").toCompletableFuture().join());
        }
    }
    @Test void l3LiteV2HostSupportsSessionManagerCatalogWorkspacesAndFacts() throws Exception {
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        String wsId = "ws-0123456789abcdef0123456789abcdef";
        server.createContext("/", ex -> {
            String path = ex.getRequestURI().getPath();
            String body;
            int status = 200;
            if (path.equals("/api/v1/channel/v1/capabilities")) {
                body = """
                    {"protocol_version":"2","profile":"personal-text-lite-v2","deployment_mode":"local-single-user",
                     "backend_id":"backend-1","operations":{"session_read":true,"session_create":true,
                     "message_submit":true,"interaction_response":true,"session_resume":false,
                     "events_paginated":true,"receipts_lookup":true},
                     "limits":{"max_body_bytes":1048576,"max_text_bytes":65536,"max_event_page_limit":200}}""";
            } else if (path.equals("/api/v1/channel/v1/principal")) {
                body = "{\"backend_id\":\"backend-1\",\"subject_issuer\":\"w3\",\"subject\":\"user-1\"}";
            } else if (path.equals("/api/v1/channel/v1/sessions")) {
                body = """
                    {"backend_id":"backend-1","resource_epoch":1,"sessions":["ses-lite-1"],
                     "workspaces":[{"workspace_id":"%s","path":"D:/Work/Demo","label":"Demo"}]}""".formatted(wsId);
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-lite-1")) {
                body = """
                    {"backend_id":"backend-1","tenant_id":"%s","workspace_id":"%s","session_id":"ses-lite-1",
                     "resource_epoch":1,"owner":{"subject_issuer":"w3","subject":"user-1"},
                     "title":"Lite 会话","status":"idle","revision":3,"observed_at":"2026-12-01T12:00:00Z",
                     "workspace":{"workspace_id":"%s","label":"Demo"}}"""
                    .formatted(TestFixtures.TENANT, TestFixtures.WORKSPACE, wsId);
            } else {
                status = 404;
                body = "{}";
            }
            byte[] bytes = body.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(status, bytes.length);
            try (var os = ex.getResponseBody()) { os.write(bytes); }
        });
        server.start();
        try (var db = TestFixtures.db(temporary);
             var m = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), new TestFixtures.RecordingIntake(),
                 ServiceCredentialResolver.NOOP, TestFixtures.identities())) {
            TestFixtures.seed(m, "http://127.0.0.1:" + server.getAddress().getPort());
            m.lite().setProtocolMode(TestFixtures.SERVICE, L3LiteClient.MODE_LITE_V2);
            String proof = java.util.Base64.getUrlEncoder().withoutPadding()
                .encodeToString("{\"uid\":\"user-1\",\"session_proof\":\"proof-ok\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            var manager = m.access().verifySessionManager(TestFixtures.SERVICE, proof).toCompletableFuture().join();
            assertEquals(TestFixtures.call().principalRef(), manager.principalRef());
            assertEquals("user-1", manager.subject());
            var view = m.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join();
            assertEquals(1, view.candidates().size());
            var item = view.candidates().getFirst();
            assertEquals("Lite 会话", item.summary().label());
            assertEquals("Demo", item.workspaceLabel());
            assertEquals("idle", item.status());
            m.access().registerCatalogTargets(TestFixtures.call(), view.authenticationRef()).toCompletableFuture().join();
            var workspaces = m.access().creationWorkspaces(TestFixtures.call(), TestFixtures.SERVICE).toCompletableFuture().join();
            assertEquals(1, workspaces.size());
            assertEquals("Demo", workspaces.getFirst().label());
            var ownerships = m.access().targetOwnerships(TestFixtures.call()).toCompletableFuture().join();
            assertTrue(ownerships.stream().anyMatch(o -> o.targetRef().equals(item.summary().targetRef())
                && o.ownerPrincipalRef().equals(TestFixtures.call().principalRef())));
        } finally {
            server.stop(0);
        }
    }
}
