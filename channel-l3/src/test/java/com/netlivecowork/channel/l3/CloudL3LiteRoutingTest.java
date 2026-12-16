package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.infra.Db;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CloudL3LiteRoutingTest {

    @TempDir
    Path temporary;

    @Test
    void privateHttpBackendSwitchAllowsOnlyPrivateTargetsAndRejectsPublicHttp() {
        String prior = System.getProperty("channel.allowPrivateHttpBackends");
        try {
            System.setProperty("channel.allowPrivateHttpBackends", "false");
            assertDoesNotThrow(() -> new BackendService("svc-loopback", "t", "w", "Loopback",
                "http://127.0.0.1:8080", AccessType.CLOUD, "cred", true));
            assertDoesNotThrow(() -> new BackendService("svc-https", "t", "w", "HTTPS",
                "https://cloud.example.com", AccessType.CLOUD, "cred", true));
            assertThrows(IllegalArgumentException.class, () -> new BackendService("svc-rfc1918", "t", "w", "Private",
                "http://10.243.162.202:8000", AccessType.CLOUD, "cred", true));
            assertThrows(IllegalArgumentException.class, () -> new BackendService("svc-container", "t", "w", "Container",
                "http://openresty:8000", AccessType.CLOUD, "cred", true));

            System.setProperty("channel.allowPrivateHttpBackends", "true");
            assertDoesNotThrow(() -> new BackendService("svc-10", "t", "w", "RFC1918-10",
                "http://10.243.162.202:8000", AccessType.CLOUD, "cred", true));
            assertDoesNotThrow(() -> new BackendService("svc-192", "t", "w", "RFC1918-192",
                "http://192.168.1.10:8000", AccessType.CLOUD, "cred", true));
            assertDoesNotThrow(() -> new BackendService("svc-172", "t", "w", "RFC1918-172",
                "http://172.18.0.5:8000", AccessType.CLOUD, "cred", true));
            assertDoesNotThrow(() -> new BackendService("svc-docker", "t", "w", "Container",
                "http://openresty:8000", AccessType.CLOUD, "cred", true));
            assertThrows(IllegalArgumentException.class, () -> new BackendService("svc-pub-domain", "t", "w", "Public",
                "http://example.com:8000", AccessType.CLOUD, "cred", true));
            assertThrows(IllegalArgumentException.class, () -> new BackendService("svc-pub-ip", "t", "w", "PublicIP",
                "http://8.8.8.8:8000", AccessType.CLOUD, "cred", true));
        } finally {
            if (prior == null) System.clearProperty("channel.allowPrivateHttpBackends");
            else System.setProperty("channel.allowPrivateHttpBackends", prior);
        }
    }

    @Test
    void cloudMultiUserLiteProtocolDelegationHintWakeupAndOfflineDesktopIsolation() throws Exception {
        String cloudWsId = "ws_000000000000000000000001";
        List<String> seenDelegationPaths = new CopyOnWriteArrayList<>();
        List<String> seenBearerPaths = new CopyOnWriteArrayList<>();
        List<String> seenAuthConflicts = new CopyOnWriteArrayList<>();
        AtomicInteger eventPulls = new AtomicInteger();
        var lastMsgRequestKey = new java.util.concurrent.atomic.AtomicReference<String>("");

        HttpServer cloudServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        cloudServer.createContext("/", ex -> {
            String path = ex.getRequestURI().getPath();
            String query = ex.getRequestURI().getRawQuery();
            String del = ex.getRequestHeaders().getFirst("X-Channel-Delegation");
            String auth = ex.getRequestHeaders().getFirst("Authorization");
            if (del != null && !del.isBlank() && auth != null && !auth.isBlank()) {
                seenAuthConflicts.add(ex.getRequestMethod() + " " + path);
            }
            if (del != null && !del.isBlank()) {
                seenDelegationPaths.add(ex.getRequestMethod() + " " + path);
            }
            if (auth != null && !auth.isBlank()) {
                seenBearerPaths.add(ex.getRequestMethod() + " " + path + " => " + auth);
            }
            int status = 200;
            String body;
            if (path.equals("/api/v1/channel/v1/capabilities")) {
                if (del == null || del.isBlank()) {
                    status = 401;
                    body = "{\"error\":{\"code\":\"AUTH_REQUIRED\",\"message\":\"missing capabilities delegation\"}}";
                } else {
                    body = """
                        {"protocol_version":"2","profile":"personal-text-lite-v2","deployment_mode":"cloud-multi-user",
                         "backend_id":"cloud-backend","operations":{"session_read":true,"session_create":true,
                         "message_submit":true,"interaction_response":true,"session_resume":false,
                         "events_paginated":true,"receipts_lookup":true,"history_read":true},
                         "limits":{"max_body_bytes":1048576,"max_text_bytes":65536,"max_event_page_limit":200}}""";
                }
            } else if (path.equals("/api/v1/channel/v1/sessions") && "GET".equals(ex.getRequestMethod())) {
                if ((del == null || del.isBlank()) && (auth == null || !auth.startsWith("Bearer "))) {
                    status = 401;
                    body = "{\"error\":{\"code\":\"AUTH_REQUIRED\",\"message\":\"missing delegation or user jwt\"}}";
                } else {
                    body = """
                        {"backend_id":"cloud-backend","resource_epoch":1,"sessions":["ses-cloud-1"],
                         "session_details":[{"backend_id":"cloud-backend","tenant_id":"%s","workspace_id":"%s",
                           "session_id":"ses-cloud-1","resource_epoch":1,"title":"云端任务",
                           "workspace_label":"云端工作空间","session_workspace_id":"%s","status":"idle",
                           "owner":{"subject_issuer":"w3","subject":"surrogate-alice"}}],
                         "workspaces":[{"workspace_id":"%s","path":"cloud://workspace","label":"云端工作空间"}]}"""
                        .formatted(TestFixtures.TENANT, TestFixtures.WORKSPACE, cloudWsId, cloudWsId);
                }
            } else if (path.equals("/api/v1/channel/v1/sessions") && "POST".equals(ex.getRequestMethod())) {
                String reqText = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String rk = com.netlivecowork.channel.contract.json.Json.read(reqText).path("request_key").asText();
                body = """
                    {"request_key":"%s","status":"accepted","session_id":"ses-cloud-new","resource_epoch":1,
                     "receipt":{"request_id":"create:%s","action":"session.create","owner":"surrogate-alice",
                                "session_id":"ses-cloud-new","resource_epoch":1,"state":"accepted"}}"""
                    .formatted(rk, rk);
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-cloud-new") && "GET".equals(ex.getRequestMethod())) {
                body = """
                    {"backend_id":"cloud-backend","tenant_id":"%s","workspace_id":"%s","session_id":"ses-cloud-new",
                     "resource_epoch":1,"owner":{"subject_issuer":"w3","subject":"surrogate-alice"},
                     "title":"新建云端会话","status":"idle","revision":1,"observed_at":"2026-12-10T10:00:00Z",
                     "workspace":{"workspace_id":"%s","label":"云端工作空间"}}"""
                    .formatted(TestFixtures.TENANT, TestFixtures.WORKSPACE, cloudWsId);
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-cloud-1") && "GET".equals(ex.getRequestMethod())) {
                body = """
                    {"backend_id":"cloud-backend","tenant_id":"%s","workspace_id":"%s","session_id":"ses-cloud-1",
                     "resource_epoch":1,"owner":{"subject_issuer":"w3","subject":"surrogate-alice"},
                     "title":"云端任务","status":"idle","revision":1,"observed_at":"2026-12-10T10:00:00Z",
                     "workspace":{"workspace_id":"%s","label":"云端工作空间"}}"""
                    .formatted(TestFixtures.TENANT, TestFixtures.WORKSPACE, cloudWsId);
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-cloud-1/messages") && "POST".equals(ex.getRequestMethod())) {
                String reqText = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                String rk = com.netlivecowork.channel.contract.json.Json.read(reqText).path("request_key").asText();
                lastMsgRequestKey.set(rk);
                body = """
                    {"request_key":"%s","action":"message.submit","status":"accepted","session_id":"ses-cloud-1","task_id":"task-c1","resource_epoch":1,
                     "receipt":{"request_id":"channel:%s","action":"message.submit","owner":"surrogate-alice",
                                "session_id":"ses-cloud-1","task_id":"task-c1","resource_epoch":1,"state":"accepted"}}"""
                    .formatted(rk, rk);
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-cloud-1/events")) {
                int pull = eventPulls.incrementAndGet();
                if (pull == 1) {
                    body = """
                        {"session_id":"ses-cloud-1","resource_epoch":1,"next_cursor":"d:2","has_more":false,"events":[
                          {"version":"1","eventId":"ev-hint-1","type":"message.ready","occurredAt":"2026-12-10T10:00:00Z",
                           "correlation":{"requestKey":"%s"},
                           "resource":{"sessionId":"ses-cloud-1","taskId":"task-c1"},"cursor":"d:2",
                           "payload":{"backendMessageId":"m-c1","revision":1,
                                      "content":[{"partId":"p1","type":"text","text":"hint wakeup ok","format":"plain"}]}}]}"""
                        .formatted(lastMsgRequestKey.get());
                } else {
                    body = "{\"session_id\":\"ses-cloud-1\",\"resource_epoch\":1,\"next_cursor\":\"d:2\",\"has_more\":false,\"events\":[]}";
                }
            } else if (path.equals("/api/v1/channel/v1/sessions/ses-cloud-new/events")) {
                body = "{\"session_id\":\"ses-cloud-new\",\"resource_epoch\":1,\"next_cursor\":\"d:0\",\"has_more\":false,\"events\":[]}";
            } else {
                status = 404;
                body = "{}";
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(status, bytes.length);
            try (var os = ex.getResponseBody()) {
                os.write(bytes);
            }
        });
        cloudServer.start();

        BackendIdentityResolver identities = new BackendIdentityResolver() {
            @Override
            public Registration registration(String serviceRef) {
                if ("svc-cloud".equals(serviceRef)) {
                    return new Registration("cloud-backend", "cli-cloud", TestFixtures.TENANT, TestFixtures.WORKSPACE, "w3-cloud-lite");
                }
                return new Registration("desktop-backend", "cli-desktop", TestFixtures.TENANT, TestFixtures.WORKSPACE, "w3-desktop-session");
            }
            @Override
            public String principalRef(String serviceRef, String issuer, String subject) {
                if ("w3".equals(issuer) && ("surrogate-alice".equals(subject) || "alice".equals(subject))) {
                    return "user-alice";
                }
                return null;
            }
            @Override
            public Delegation capabilitiesDelegation(String serviceRef, String path) {
                if (!"svc-cloud".equals(serviceRef)) return null;
                return new Delegation("signed-capabilities-delegation", "w3", "", Instant.now().plusSeconds(60));
            }
            @Override
            public Delegation catalogIdentity(TrustedCall call, String serviceRef) {
                if (!"user-alice".equals(call.principalRef())) return null;
                String subject = "svc-cloud".equals(serviceRef) ? "surrogate-alice" : "alice";
                return new Delegation("signed-cloud-delegation", "w3", subject, Instant.now().plusSeconds(60));
            }
            @Override
            public Delegation obtain(TrustedCall call, BackendCallBinding binding) {
                if (!"user-alice".equals(call.principalRef())) return null;
                String subject = "cloud-backend".equals(binding.backendId()) ? "surrogate-alice" : "alice";
                return new Delegation("signed-cloud-delegation", "w3", subject, Instant.now().plusSeconds(60));
            }
        };

        var intake = new TestFixtures.RecordingIntake();
        try (Db db = TestFixtures.db(temporary);
             L3Module l3 = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake,
                 ServiceCredentialResolver.NOOP, identities)) {
            // 1. Offline desktop service (unreachable port) + Online cloud L3-lite service (no static credentialRef)
            l3.registry().upsertService(new BackendService("svc-desktop-offline", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Offline Desktop", "http://127.0.0.1:1", AccessType.LOCAL, "cred-d", true));
            l3.registry().upsertService(new BackendService("svc-cloud", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Cloud Runtime", "http://127.0.0.1:" + cloudServer.getAddress().getPort(), AccessType.CLOUD, null, true));
            l3.lite().setProtocolMode("svc-cloud", L3LiteClient.MODE_LITE_V2);

            // 2a. Track 1: Live Substrate user JWT pass-through (desktop control plane) sends Authorization: Bearer <jwt>,
            //     never X-Channel-Delegation and never static service token.
            TrustedCall aliceWithLiveJwt = new TrustedCall(TestFixtures.TENANT, TestFixtures.WORKSPACE, "entry-1",
                "user-alice", "auth-1", 1, Instant.now().plusSeconds(60), null, "live-substrate-jwt-token");
            var jwtCatalog = l3.access().discoverOwnedSessions(aliceWithLiveJwt).toCompletableFuture().join();
            assertEquals(1, jwtCatalog.candidates().size());
            assertTrue(seenBearerPaths.contains("GET /api/v1/channel/v1/sessions => Bearer live-substrate-jwt-token"));
            assertTrue(seenDelegationPaths.contains("GET /api/v1/channel/v1/capabilities"));
            assertFalse(seenDelegationPaths.contains("GET /api/v1/channel/v1/sessions"),
                "Live user JWT pass-through must not attach X-Channel-Delegation");

            TrustedCall alice = new TrustedCall(TestFixtures.TENANT, TestFixtures.WORKSPACE, "entry-1", "user-alice", "auth-1", 1,
                Instant.now().plusSeconds(60));

            // 2b. Track 2: Discover without live user JWT uses X-Channel-Delegation (no Authorization header)
            var catalog = l3.access().discoverOwnedSessions(alice).toCompletableFuture().join();
            assertEquals(1, catalog.candidates().size());
            var candidate = catalog.candidates().getFirst();
            assertEquals("cloud", candidate.location());
            assertEquals("云端工作空间", candidate.workspaceLabel());
            assertNotNull(candidate.workspaceRef());
            assertEquals(1, catalog.degradedSources().size());
            assertEquals("local", catalog.degradedSources().getFirst().location());
            assertEquals("svc-desktop-offline", catalog.degradedSources().getFirst().serviceRef());

            l3.access().registerCatalogTargets(alice, catalog.authenticationRef()).toCompletableFuture().join();

            // 3. Creation workspaces & /new succeed on cloud while desktop is offline
            var workspaces = l3.access().creationWorkspaces(alice, null).toCompletableFuture().join();
            assertEquals(1, workspaces.size());
            assertEquals("云端工作空间", workspaces.getFirst().label());
            assertEquals("cloud", workspaces.getFirst().location());

            var created = l3.access().createSession(alice, "rk-cloud-new-1", workspaces.getFirst().sessionWorkspaceRef(),
                "新建云端会话", false).toCompletableFuture().join();
            assertNotNull(created.session().targetRef());
            assertEquals("新建云端会话", created.session().label());
            assertTrue(seenDelegationPaths.contains("GET /api/v1/channel/v1/sessions"));
            assertTrue(seenDelegationPaths.contains("POST /api/v1/channel/v1/sessions"));

            // 4. Submit message to cloud session & verify wakeup hint pulls correlated reply with delegation header
            var cmd = new CommandPacket("1", "cmd-cloud-1", CommandType.INPUT_SUBMIT, Instant.now(),
                new Correlation("flow-1", null),
                new PacketContext(TestFixtures.TENANT, TestFixtures.WORKSPACE, candidate.summary().targetRef(), "op-cloud-msg-1", null),
                new Producer(Layer.L2, "l2-app"), new Actor("user-alice", null),
                new CommandPayload.InputSubmit(ChannelMessage.of("msg-1", new ContentPart.Text("p1", "hello cloud")),
                    ChannelOperation.Interpretation.LITERAL));
            var outcome = l3.access().submitCommand(cmd, alice).toCompletableFuture().join();
            assertEquals(DispatchStatus.AGENT_ACCEPTED, outcome.status(), () -> "unexpected outcome: " + outcome.error());
            assertTrue(seenDelegationPaths.contains("POST /api/v1/channel/v1/sessions/ses-cloud-1/messages"));

            l3.onSessionEventHint("svc-cloud", "ses-cloud-1");
            long deadline = System.currentTimeMillis() + 3000;
            while (intake.received().isEmpty() && System.currentTimeMillis() < deadline) {
                l3.forwardOnce(50);
                Thread.sleep(25);
            }
            assertEquals(1, intake.received().size());
            assertTrue(seenDelegationPaths.contains("GET /api/v1/channel/v1/sessions/ses-cloud-1/events"));
            assertTrue(seenAuthConflicts.isEmpty(), "Never send both Authorization and X-Channel-Delegation: " + seenAuthConflicts);
        } finally {
            cloudServer.stop(0);
        }
    }
}
