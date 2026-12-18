package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.TargetSummary;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OwnershipRefreshIsolationTest {

    private static final String LITE_CAPS = """
        {"protocol_version":"2","profile":"personal-text-lite-v2","deployment_mode":"local-single-user",
         "backend_id":"backend-1","operations":{"session_read":true,"session_create":true,
         "message_submit":true,"interaction_response":true,"session_resume":false,
         "events_paginated":true,"receipts_lookup":true},
         "limits":{"max_body_bytes":1048576,"max_text_bytes":65536,"max_event_page_limit":200}}""";

    @Test
    void offlineConnectorSkippedAndOnlineLiteUsesSingleBulkRequest(@TempDir Path temporary) throws Exception {
        AtomicInteger listDetailsCalls = new AtomicInteger();
        AtomicInteger singleDetailCalls = new AtomicInteger();
        HttpServer onlineServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        onlineServer.createContext("/api/v1/channel/v1/", ex -> {
            String path = ex.getRequestURI().getPath();
            String query = ex.getRequestURI().getQuery();
            int status = 200;
            String body;
            if (path.endsWith("/capabilities")) {
                body = LITE_CAPS;
            } else if (path.endsWith("/sessions") && "include_details=true".equals(query)) {
                listDetailsCalls.incrementAndGet();
                body = "{\"backend_id\":\"" + TestBackend.BACKEND_ID + "\",\"resource_epoch\":1,"
                    + "\"sessions\":[\"ses-a\",\"ses-b\",\"ses-c\"],\"workspaces\":[],"
                    + "\"session_details\":["
                    + "{\"backend_id\":\"" + TestBackend.BACKEND_ID + "\",\"tenant_id\":\"" + TestFixtures.TENANT
                    + "\",\"workspace_id\":\"" + TestFixtures.WORKSPACE + "\",\"session_id\":\"ses-a\",\"resource_epoch\":1,"
                    + "\"owner\":{\"subject_issuer\":\"w3\",\"subject\":\"user-1\"},\"title\":\"A\",\"status\":\"idle\",\"revision\":1},"
                    + "{\"backend_id\":\"" + TestBackend.BACKEND_ID + "\",\"tenant_id\":\"" + TestFixtures.TENANT
                    + "\",\"workspace_id\":\"" + TestFixtures.WORKSPACE + "\",\"session_id\":\"ses-b\",\"resource_epoch\":1,"
                    + "\"owner\":{\"subject_issuer\":\"w3\",\"subject\":\"user-1\"},\"title\":\"B\",\"status\":\"idle\",\"revision\":1},"
                    + "{\"backend_id\":\"" + TestBackend.BACKEND_ID + "\",\"tenant_id\":\"" + TestFixtures.TENANT
                    + "\",\"workspace_id\":\"" + TestFixtures.WORKSPACE + "\",\"session_id\":\"ses-c\",\"resource_epoch\":1,"
                    + "\"owner\":{\"subject_issuer\":\"w3\",\"subject\":\"user-1\"},\"title\":\"C\",\"status\":\"idle\",\"revision\":1}"
                    + "]}";
            } else if (path.contains("/sessions/")) {
                singleDetailCalls.incrementAndGet();
                String sid = path.substring(path.lastIndexOf('/') + 1);
                body = "{\"backend_id\":\"" + TestBackend.BACKEND_ID + "\",\"tenant_id\":\"" + TestFixtures.TENANT
                    + "\",\"workspace_id\":\"" + TestFixtures.WORKSPACE + "\",\"session_id\":\"" + sid + "\",\"resource_epoch\":1,"
                    + "\"owner\":{\"subject_issuer\":\"w3\",\"subject\":\"user-1\"},\"title\":\"" + sid + "\",\"status\":\"idle\",\"revision\":1}";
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
        onlineServer.start();

        // Also spin up a hung/slow service to verify per-service timeout isolation never drops the healthy service.
        HttpServer slowServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        slowServer.createContext("/api/v1/channel/v1/", ex -> {
            try {
                Thread.sleep(5_000L);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            byte[] bytes = "{}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(504, bytes.length);
            try (var os = ex.getResponseBody()) {
                os.write(bytes);
            }
        });
        slowServer.start();

        try (var db = TestFixtures.db(temporary);
             var m = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(1_200L, 2, false, false),
                 new TestFixtures.RecordingIntake(), ServiceCredentialResolver.NOOP, TestFixtures.identities())) {
            // 1. Register an online L3-lite service with 3 targets.
            String onlineUrl = "http://127.0.0.1:" + onlineServer.getAddress().getPort();
            m.registry().upsertService(new BackendService("svc-online", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Online Lite", onlineUrl, AccessType.LOCAL, "cred-1", true));
            m.lite().setProtocolMode("svc-online", L3LiteClient.MODE_LITE_V2);
            List<String> onlineTargets = List.of("target-a", "target-b", "target-c");
            List<String> onlineSessions = List.of("ses-a", "ses-b", "ses-c");
            for (int i = 0; i < onlineTargets.size(); i++) {
                m.registry().upsertTarget(new TargetRegistration(onlineTargets.get(i), TestFixtures.TENANT,
                    TestFixtures.WORKSPACE, "user-1", "svc-online", onlineSessions.get(i), 1L,
                    "S" + i, null, List.of("text"), TargetSummary.Availability.ONLINE, 1L, true));
            }

            // 2. Register an offline CONNECTOR service with 20 targets (device never connected).
            m.registry().upsertLiteConnectorService(new BackendService("svc-offline-conn", TestFixtures.TENANT,
                TestFixtures.WORKSPACE, "Offline Desktop", "", AccessType.CONNECTOR, "cred-2", true, "dev-offline-1"));
            List<String> allRefs = new ArrayList<>(onlineTargets);
            for (int i = 0; i < 20; i++) {
                String ref = "target-offline-" + i;
                allRefs.add(ref);
                m.registry().upsertTarget(new TargetRegistration(ref, TestFixtures.TENANT,
                    TestFixtures.WORKSPACE, "user-1", "svc-offline-conn", "ses-off-" + i, 1L,
                    "Off" + i, null, List.of("text"), TargetSummary.Availability.ONLINE, 1L, true));
            }

            // 3. Register a slow/hung service with 1 target.
            String slowUrl = "http://127.0.0.1:" + slowServer.getAddress().getPort();
            m.registry().upsertService(new BackendService("svc-slow", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Slow Backend", slowUrl, AccessType.LOCAL, "cred-3", true));
            m.lite().setProtocolMode("svc-slow", L3LiteClient.MODE_LITE_V2);
            m.registry().upsertTarget(new TargetRegistration("target-slow", TestFixtures.TENANT,
                TestFixtures.WORKSPACE, "user-1", "svc-slow", "ses-slow", 1L,
                "Slow", null, List.of("text"), TargetSummary.Availability.ONLINE, 1L, true));
            allRefs.add("target-slow");

            Instant before = Instant.now();
            var facts = m.access().targetOwnerships(TestFixtures.call(), allRefs).toCompletableFuture().join();

            // Must return all 3 online targets despite offline connector + hung service, using 1 bulk HTTP call.
            assertEquals(3, facts.size());
            assertEquals(1, listDetailsCalls.get(),
                "Multiple L3-lite targets on one service must use a single bulk GET /sessions?include_details=true");
            assertEquals(0, singleDetailCalls.get(), "Bulk fast-path should avoid per-session detail calls");
            for (var fact : facts) {
                assertEquals("user-1", fact.ownerPrincipalRef());
                assertTrue(fact.validUntil().isAfter(before.plusSeconds(120)),
                    "L3-lite ownership TTL should be 180s (at least >120s)");
            }

            // Single-target scoped refresh must only hit that 1 session (no bulk list).
            var singleFacts = m.access().targetOwnerships(TestFixtures.call(), List.of("target-a")).toCompletableFuture().join();
            assertEquals(1, singleFacts.size());
            assertEquals("target-a", singleFacts.getFirst().targetRef());
            assertEquals(1, singleDetailCalls.get(), "Single-target refresh should call GET /sessions/{id} once");
        } finally {
            onlineServer.stop(0);
            slowServer.stop(0);
        }
    }

    @Test
    void bulkTransportFailureBailsOutWithoutPerTargetLoop(@TempDir Path temporary) throws Exception {
        AtomicInteger bulkCalls = new AtomicInteger();
        AtomicInteger singleDetailCalls = new AtomicInteger();
        HttpServer failingServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        failingServer.createContext("/api/v1/channel/v1/", ex -> {
            String path = ex.getRequestURI().getPath();
            String query = ex.getRequestURI().getQuery();
            int status = 200;
            String body;
            if (path.endsWith("/capabilities")) {
                body = LITE_CAPS;
            } else if (path.endsWith("/sessions") && "include_details=true".equals(query)) {
                bulkCalls.incrementAndGet();
                status = 503;
                body = "{\"error\":\"host_busy\"}";
            } else if (path.contains("/sessions/")) {
                singleDetailCalls.incrementAndGet();
                status = 503;
                body = "{\"error\":\"host_busy\"}";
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
        failingServer.start();
        try (var db = TestFixtures.db(temporary);
             var m = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(1_500L, 2, false, false),
                 new TestFixtures.RecordingIntake(), ServiceCredentialResolver.NOOP, TestFixtures.identities())) {
            String url = "http://127.0.0.1:" + failingServer.getAddress().getPort();
            m.registry().upsertService(new BackendService("svc-failing", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Failing Lite", url, AccessType.LOCAL, "cred-1", true));
            m.lite().setProtocolMode("svc-failing", L3LiteClient.MODE_LITE_V2);
            List<String> refs = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                String ref = "target-fail-" + i;
                refs.add(ref);
                m.registry().upsertTarget(new TargetRegistration(ref, TestFixtures.TENANT,
                    TestFixtures.WORKSPACE, "user-1", "svc-failing", "ses-fail-" + i, 1L,
                    "F" + i, null, List.of("text"), TargetSummary.Availability.ONLINE, 1L, true));
            }
            var facts = m.access().targetOwnerships(TestFixtures.call(), refs).toCompletableFuture().join();
            assertTrue(facts.isEmpty());
            assertEquals(1, bulkCalls.get());
            assertEquals(0, singleDetailCalls.get(),
                "Transport/5xx error on bulk GET /sessions?include_details=true must not fall back to looping per target");
        } finally {
            failingServer.stop(0);
        }
    }
}
