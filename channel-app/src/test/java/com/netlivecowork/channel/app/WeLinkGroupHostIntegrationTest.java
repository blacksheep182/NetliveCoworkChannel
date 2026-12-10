package com.netlivecowork.channel.app;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.*;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterFactory;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterInstance;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeSidecarClient;
import com.netlivecowork.channel.l2.L2Module;
import com.netlivecowork.channel.l2.L2Settings;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.netlivecowork.channel.l3.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exercises the Java signer and the real Python Host HTTP and receipt stack. */
class WeLinkGroupHostIntegrationTest {
    private static final String TENANT = "tenant-1";
    private static final String WORKSPACE = "ws-1";
    private static final String SERVICE = "service-fixture";
    private static final String ENTRY = "welink-entry";
    private static final String ROOM = "room-fixture";
    private static final String GROUP = "wg-" + Digests.sha256(Json.write(Json.arr().add(TENANT).add(WORKSPACE).add(ENTRY).add(1).add(ROOM)));
    @TempDir Path directory;

    @Test void javaCreatesDedicatedSessionAndSubmitsAsTheSecondMember() throws Exception {
        String host = System.getProperty("welink.fixture.host", "");
        assumeTrue(!host.isBlank(), "set welink.fixture.host to the Python Host checkout");
        Path root = Path.of(host).toAbsolutePath();
        Path python = Path.of(System.getProperty("welink.fixture.python", root.resolve(".venv/Scripts/python.exe").toString()));
        Path log = directory.resolve("fixture.log");
        Process process = new ProcessBuilder(python.toString(), "-m", "tests.welink_host_fixture")
            .directory(root.toFile()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        String url = null;
        try {
            String marker = "WELINK_FIXTURE_PORT=";
            for (int i = 0; i < 400 && process.isAlive(); i++) {
                try (var lines = Files.lines(log)) {
                    var port = lines.filter(line -> line.startsWith(marker)).findFirst();
                    if (port.isPresent()) {
                        url = "http://127.0.0.1:" + port.get().substring(marker.length());
                        break;
                    }
                }
                Thread.sleep(50);
            }
            assertNotNull(url, Files.readString(log));
            try (var db = Db.file(directory.resolve("channel.db"));
                 var l3 = new L3Module(db, Clock.systemUTC(), L3Settings.defaults(), null,
                     ignored -> "welink-fixture-secret", identities())) {
                l3.registry().upsertService(new BackendService(SERVICE, TENANT, WORKSPACE,
                    "Fixture", url, AccessType.LOCAL, "fixture-credential", true));
                var backend = l3.access();
                var owner = call("alice", "session.create");
                var workspaces = backend.creationWorkspaces(owner, SERVICE).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(1, workspaces.size());
                String workspace = workspaces.getFirst().sessionWorkspaceRef();
                var created = backend.createSession(owner, "fixture-create", workspace, "", false).toCompletableFuture().get(5, TimeUnit.SECONDS);
                String target = created.session().targetRef();
                assertEquals("user-alice", created.ownership().ownerPrincipalRef());
                var recovered = backend.createSession(owner, "fixture-create", workspace, "", true).toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(target, recovered.session().targetRef());
                var member = call("bob", "message.submit");
                assertEquals(com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness.READY,
                    backend.groupReadiness(target, member).toCompletableFuture().get(5, TimeUnit.SECONDS));
                String operation = runSimulatedWeLink(db, backend, created, workspace);
                assertEquals(DispatchStatus.AGENT_ACCEPTED,
                    backend.lookupOperation(operation, member).toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            }
        } finally {
            if (url != null && process.isAlive()) {
                try (var http = java.net.http.HttpClient.newHttpClient()) {
                    http.send(java.net.http.HttpRequest.newBuilder(java.net.URI.create(url + "/__fixture/stop"))
                        .timeout(java.time.Duration.ofSeconds(2)).header("Authorization", "Bearer welink-fixture-secret")
                        .POST(java.net.http.HttpRequest.BodyPublishers.noBody()).build(),
                        java.net.http.HttpResponse.BodyHandlers.discarding());
                } catch (java.io.IOException ignored) {}
            }
            if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly();
        }
    }

    private static String runSimulatedWeLink(Db db, BackendAccessPort backend, SessionCreation.Created created, String workspace) throws Exception {
        var clock = Clock.systemUTC();
        String target = created.session().targetRef();
        var sent = new CompletableFuture<Void>();
        var replies = new ConcurrentHashMap<String, com.fasterxml.jackson.databind.JsonNode>();
        Path script = Path.of("..", "bridge-runtime-sidecar", "test", "welink-fixture.mjs").toAbsolutePath().normalize();
        var realFactory = new BridgeRuntimeAdapterFactory();
        AdapterFactory fixture = new AdapterFactory() {
            @Override public AdapterDescriptor describe() { return realFactory.describe(); }
            @Override public ValidationResult validateConfig(AdapterConfig config) { return realFactory.validateConfig(config); }
            @Override public AdapterInstance create(AdapterInstanceConfig config, AdapterHost host) {
                var secrets = new SecretAccess() {
                    @Override public CompletionStage<SecretValue> read(String name) {
                        return CompletableFuture.completedFuture(new SecretValue(
                            "{\"ak\":\"fake-ak\",\"sk\":\"fake-sk\",\"assistantAccount\":\"bot-account\"}", 1, null));
                    }
                    @Override public CompletionStage<Void> replace(String name, long revision, String value) {
                        return CompletableFuture.completedFuture(null);
                    }
                };
                var facilities = new AdapterHost(host.ingress(), host.events(), secrets, host.protocolState(),
                    host.destinations(), host.files(), host.dispositions(), host.inbox());
                return new BridgeRuntimeAdapterInstance(config, facilities, adapter -> {
                    var client = new BridgeRuntimeSidecarClient("node", script, (method, data) -> {
                        if ("fixture.ready".equals(method)) {
                            host.ingress().reportWeLinkGroupAudience(new WeLinkGroupAudience(ROOM, 1,
                                Set.of("alice", "bob", "charlie"), clock.instant().plusSeconds(60))).toCompletableFuture().join();
                            return Json.obj();
                        }
                        return adapter.handleProviderRequest(method, data);
                    }, (event, data) -> {
                        if ("fixture.messagesSent".equals(event)) sent.complete(null);
                        if ("fixture.failure".equals(event)) sent.completeExceptionally(new IllegalStateException(data.path("message").asText()));
                        if ("fixture.reply".equals(event)) replies.put(data.path("account").asText(), data.path("fact"));
                    }, () -> sent.completeExceptionally(new IllegalStateException("Node sidecar exited")));
                    return new BridgeRuntimeAdapterInstance.SidecarTransport() {
                        @Override public void start() { client.start(); }
                        @Override public boolean isRunning() { return client.isRunning(); }
                        @Override public CompletableFuture<com.fasterxml.jackson.databind.JsonNode> request(
                                String method, com.fasterxml.jackson.databind.node.ObjectNode data, long timeout) {
                            return client.request(method, data, timeout);
                        }
                        @Override public void close() { client.close(); }
                    };
                });
            }
        };
        AdapterCatalog catalog = new AdapterCatalog() {
            @Override public List<AdapterDescriptor> descriptors() { return List.of(fixture.describe()); }
            @Override public AdapterFactory factory(String type) { return fixture; }
            @Override public AdapterDescriptor descriptor(String type) { return fixture.describe(); }
        };
        try (var l2 = new L2Module(db, clock, L2Settings.standalone(TENANT, WORKSPACE), catalog, backend, null)) {
            var entry = new EntryConfig(TENANT, WORKSPACE, ENTRY, "Fixture", "bridgeruntime", 1, 1, 1, true,
                Json.obj().put("groupChatEnabled", true).put("requestRunPolicy", "forwardToProvider"), Map.of(), null, "default");
            new EntryRepository(db, clock).save(entry, "welink:" + ENTRY);
            var directory = new DirectoryRepository(db, clock);
            directory.upsertTarget(new DirectoryRepository.TargetRow(target, TENANT, WORKSPACE, null, created.session().label(),
                List.of("text"), TargetSummary.Availability.ONLINE, null, 1));
            var ownership = created.ownership();
            directory.applyOwnership(target, TENANT, WORKSPACE, ownership.ownerPrincipalRef(), ownership.resourceEpoch(),
                ownership.revision(), ownership.validUntil());
            directory.bindIdentity(ENTRY, 1, "USER", "alice", "user-alice");
            directory.bindIdentity(ENTRY, 1, "USER", "bob", "user-bob");
            db.update("""
                INSERT INTO l2_welink_groups(group_ref,tenant_ref,workspace_ref,entry_ref,account_epoch,platform_group_id,
                  owner_ref,owner_account,session_workspace_ref,disclosed_audience_revision,revision)
                VALUES(?,?,?,?,1,?,?,?,?,1,2)
                """, GROUP, TENANT, WORKSPACE, ENTRY, ROOM, "user-alice", "alice", workspace);
            db.update("INSERT INTO l2_welink_group_sessions(target_ref,group_ref) VALUES(?,?)", target, GROUP);
            db.update("""
                INSERT INTO l2_welink_group_members(group_ref,account,principal_ref,w3_subject,revision,can_submit,can_approve)
                VALUES(?,'bob','user-bob','bob',1,1,0)
                """, GROUP);
            String scope = "scope-" + Digests.sha256(String.join("\0", TENANT, WORKSPACE, ENTRY, "1", "welink-group", ROOM, "")).substring(0, 23);
            assertTrue(directory.compareAndSetSelection(TENANT, WORKSPACE, scope, workspace, target, 0, "user-alice"));
            l2.start();
            sent.get(10, TimeUnit.SECONDS);
            String first = awaitDispatched(db, l2, "alice");
            assertEquals("PENDING_DISPATCH", db.<String>queryOne("""
                SELECT status FROM l2_inbox_operations WHERE entry_ref=? AND caller_ref='user-bob'
                """, row -> row.getString(1), ENTRY));
            simulateCompletion(l2, target, first, "alice");
            String second = awaitDispatched(db, l2, "bob");
            simulateCompletion(l2, target, second, "bob");
            for (int i = 0; i < 80 && !(replies.containsKey("alice") && replies.containsKey("bob")); i++) {
                l2.tick();
                Thread.sleep(100);
            }
            for (String account : List.of("alice", "bob")) {
                var fact = replies.get(account);
                assertNotNull(fact, "No reply received by " + account);
                var reference = fact.path("extParameters").path("businessExtParam");
                assertEquals("message-" + account, reference.path("quoteMessageId").asText());
                assertEquals(account, reference.path("atList").get(0).asText());
            }
            long operations = db.queryOne("SELECT COUNT(*) FROM l2_welink_group_operations", row -> row.getLong(1));
            assertEquals(2L, operations);
            return second;
        }
    }

    private static String awaitDispatched(Db db, L2Module l2, String account) throws Exception {
        for (int i = 0; i < 80; i++) {
            String operation = db.queryOne("""
                SELECT operation_ref FROM l2_inbox_operations WHERE entry_ref=? AND caller_ref=? AND status='DISPATCHED'
                """, row -> row.getString(1), ENTRY, "user-" + account);
            if (operation != null) return operation;
            l2.tick();
            Thread.sleep(100);
        }
        var states = db.query("SELECT caller_ref,status FROM l2_inbox_operations WHERE entry_ref=?",
            row -> row.getString(1) + "=" + row.getString(2), ENTRY);
        return fail("The simulated WeLink group input did not reach the Python Host for " + account + ". " + states);
    }

    private static void simulateCompletion(L2Module l2, String target, String operation, String actor) {
        String message = "mock-result-" + actor;
        Instant timestamp = Instant.now();
        var ready = new VerifiedBackendEvent(message, new EventSource(SERVICE, message), operation, target, null,
            EventType.MESSAGE_READY, timestamp, null,
            new AgentEventPayload.MessageReady(List.of(new NormalizedContentPart.Text("text", "回复 " + actor, null)), message, null));
        var done = new VerifiedBackendEvent("done-" + actor, new EventSource(SERVICE, "done-" + actor),
            operation, target, null, EventType.TASK_COMPLETED, timestamp, null,
            new AgentEventPayload.TaskCompleted("task-" + actor, 2, List.of(message), List.of()));
        assertTrue(l2.intake().receiveEvent(ready).toCompletableFuture().join().accepted());
        assertTrue(l2.intake().receiveEvent(done).toCompletableFuture().join().accepted());
    }

    private static TrustedCall call(String subject, String action) {
        return new TrustedCall(TENANT, WORKSPACE, ENTRY, "user-" + subject,
            null, 1, null, new WeLinkGroupExecution(GROUP, "alice", subject, 2, action));
    }

    private static BackendIdentityResolver identities() {
        return new BackendIdentityResolver() {
            @Override public Registration registration(String serviceRef) {
                return new Registration("welink-fixture", "client-fixture", TENANT, WORKSPACE, "w3-desktop-session");
            }
            @Override public String principalRef(String serviceRef, String issuer, String subject) {
                return "w3".equals(issuer) ? "user-" + subject : null;
            }
            @Override public Delegation obtain(TrustedCall call, BackendCallBinding binding) { return null; }
            @Override public Delegation catalogIdentity(TrustedCall call, String serviceRef) {
                return new Delegation("fixture-catalog", "w3", "alice", Instant.now().plusSeconds(30));
            }
        };
    }
}
