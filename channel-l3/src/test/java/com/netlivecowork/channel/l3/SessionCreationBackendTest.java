package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SessionCreationBackendTest {
    @Test void onlyPreDispatchCreationFailuresAreDefinitive() {
        String epochError = "{\"error\":{\"code\":\"RESOURCE_EPOCH_MISMATCH\",\"message\":\"%s\"}}";
        var pre = new PythonBackendClient.Reply(409, epochError.formatted("Resource incarnation does not match"), null);
        var post = new PythonBackendClient.Reply(409, epochError.formatted("Native receipt belongs to another or unknown resource epoch"), null);
        assertInstanceOf(SessionCreation.NotStarted.class, SessionCreationBackend.liteCreationFailure(pre));
        assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN, SessionCreationBackend.liteCreationFailure(post).code());
        assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN, SessionCreationBackend.liteCreationFailure(
            new PythonBackendClient.Reply(403, "{}", null)).code());
        assertEquals(ChannelErrorCode.PERMISSION_DENIED, assertInstanceOf(SessionCreation.NotStarted.class,
            SessionCreationBackend.liteCreationFailure(new PythonBackendClient.Reply(403, "{\"creation_outcome\":\"not_started\"}", null))).code());
    }

    @TempDir Path temp;
    @Test void existingCreationTableKeepsItsRowsWhenAddingTheProtocolColumn() {
        try(var db=TestFixtures.db(temp)) {
            db.ddl("CREATE TABLE backend_session_creations(request_key TEXT PRIMARY KEY,service_ref TEXT,workspace_id TEXT,workspace_ref TEXT,digest TEXT)");
            db.update("INSERT INTO backend_session_creations VALUES('old','svc','w','sw','digest')");
            L3Schema.apply(db);
            L3Schema.apply(db);
            assertEquals("digest",db.queryOne("SELECT digest FROM backend_session_creations WHERE request_key='old' AND protocol_mode IS NULL",r->r.getString(1)));
        }
    }
    private static final String WORKSPACE="ws-0123456789abcdef0123456789abcdef";
    private final class Fixture implements AutoCloseable {
        final Db db=TestFixtures.db(temp);
        final TestBackend backend;
        final L3Module module;
        String key,mode="ok";int creates;
        volatile Runnable onCatalog = () -> {}, onPost = () -> {};
        Fixture(boolean sink) throws Exception {
            backend=new TestBackend(call->{
                if (call.path().endsWith("/creation-workspaces")) onCatalog.run();
                if(call.path().endsWith("/creation-workspaces") && "catalog-down".equals(mode))return TestBackend.Response.json(503,"{}");
                if(call.path().endsWith("/creation-workspaces"))return TestBackend.Response.json(200,Json.write(Json.obj().put("backend_id","backend-1")
                    .set("items", "denied".equals(mode)?Json.arr():Json.arr().add(Json.obj().put("workspace_id",WORKSPACE).put("label","Project")))));
                if(call.path().endsWith("/session-catalog")) {
                    var catalog=Json.obj().put("backend_id","backend-1");
                    catalog.set("principal",Json.obj().put("subject_issuer","w3").put("subject","user-1"));
                    catalog.set("items",Json.arr().add(Json.obj().put("session_id","created-session").put("resource_epoch",1).put("revision",1)
                        .put("title","Created").put("status","completed").put("workspace_label","Project")));
                    return TestBackend.Response.json(200,Json.write(catalog));
                }
                if(call.path().endsWith("/observe"))return TestBackend.Response.json(200,"{\"status\":\"committed\"}");
                if(call.path().equals(TestBackend.PREFIX+"/sessions") && "GET".equals(call.method())) {
                    var catalog=Json.obj().put("backend_id","backend-1").put("resource_epoch",1);
                    catalog.putArray("sessions");
                    catalog.putArray("workspaces").addObject().put("workspace_id",WORKSPACE).put("label","Project");
                    return TestBackend.Response.json(200,Json.write(catalog));
                }
                if(call.path().equals(TestBackend.PREFIX+"/sessions")) {
                    onPost.run();
                    creates++;key=Json.text(Json.read(call.body()),"request_key");
                    if("lost".equals(mode))return TestBackend.Response.json(503,"{\"error\":{\"code\":\"OUTCOME_UNKNOWN\"}}");
                    if("preflight-rejected".equals(mode))return TestBackend.Response.json(422,"{\"creation_outcome\":\"not_started\",\"error\":{\"code\":\"INVALID_REQUEST\"}}");
                    return result("wrong-key".equals(mode)?"another-request":key);
                }
                if(call.path().contains("/session-creations/")) {
                    if("expired".equals(mode))return TestBackend.Response.json(403,"{\"error\":{\"code\":\"PERMISSION_DENIED\"}}");
                    return result(key);
                }
                return TestBackend.Response.json(200,Json.write(Json.obj().put("session_id","created-session").put("resource_epoch",1).put("title","Created")
                    .put("status","completed").put("revision",1).put("observed_at",Instant.now().toString())
                    .set("workspace",Json.obj().put("workspace_id",WORKSPACE).put("label","Project"))));
            });
            backend.creation=true;backend.workspaces=true;
            module=new L3Module(db,Clock.systemUTC(),TestFixtures.settings(),new TestFixtures.RecordingIntake(),ServiceCredentialResolver.NOOP,TestFixtures.identities());
            TestFixtures.seed(module,backend.baseUrl());
            if(sink)module.events().registerSink(TestFixtures.SINK,TestFixtures.SERVICE,"fixture-only");
        }
        TestBackend.Response result(String request) {
            return TestBackend.Response.json(200,Json.write(Json.obj().put("backend_id","backend-1").put("request_key",request)
                .put("session_id","created-session").put("resource_epoch",1).put("workspace_id",WORKSPACE).put("title","Created").put("status","completed")));
        }
        String workspace(){return module.access().creationWorkspaces(TestFixtures.call()).toCompletableFuture().join().getFirst().sessionWorkspaceRef();}
        SessionCreation.Created create(String workspace,boolean lookup){return module.access().createSession(TestFixtures.call(),"original-create",workspace,"First message",lookup).toCompletableFuture().join();}
        ChannelContractException failure(String workspace,boolean lookup) {
            return assertInstanceOf(ChannelContractException.class,assertThrows(CompletionException.class,()->create(workspace,lookup)).getCause());
        }
        public void close(){module.close();backend.close();db.close();}
    }
    @Test void cutoverDuringPreflightNeverSendsOrRegistersAStaleCreation() throws Exception {
        try (var f=new Fixture(true)) {
            String ws=f.workspace();
            f.onCatalog=()->f.module.cutover().cutoverToLite(TestFixtures.SERVICE);
            var error=f.failure(ws,false);
            assertInstanceOf(SessionCreation.NotStarted.class,error);
            assertEquals(ChannelErrorCode.UNAVAILABLE,error.code());
            assertTrue(f.module.lite().isLiteEnabled(TestFixtures.SERVICE));
            assertEquals(0,f.creates);
            assertEquals(0L,(long)f.db.queryOne("SELECT COUNT(*) FROM backend_session_creations",r->r.getLong(1)));
        }
    }

    @Test void registeredCreationPreventsCutoverUntilItsPostReturns() throws Exception {
        try (var f=new Fixture(true)) {
            String ws=f.workspace();
            f.onPost=()->{
                assertEquals(1L,f.module.cutover().drainStatus(TestFixtures.SERVICE).inFlightCount());
                var conflict=assertThrows(ChannelContractException.class,()->f.module.cutover().cutoverToLite(TestFixtures.SERVICE));
                assertEquals(ChannelErrorCode.REQUEST_CONFLICT, conflict.code());
                assertThrows(ChannelContractException.class,()->f.module.lite().setProtocolMode(TestFixtures.SERVICE,L3LiteClient.MODE_LITE_V2));
            };
            assertNotNull(f.create(ws,false));
            assertEquals(1,f.creates);
            assertTrue(f.module.cutover().cutoverToLite(TestFixtures.SERVICE).readyForCutover());
        }
    }

    @Test void creationAndExistingCatalogShareTargetAndWorkspaceMapping() throws Exception {
        try(var f=new Fixture(true)) {
            String workspace=f.workspace();var created=f.create(workspace,false);
            var catalog=f.module.access().discoverOwnedSessions(TestFixtures.call()).toCompletableFuture().join();
            assertEquals(created.session().targetRef(),catalog.candidates().getFirst().summary().targetRef());
            var read=f.module.access().query(TestFixtures.command("read-created",created.session().targetRef(),CommandType.SESSION_GET,new CommandPayload.SessionGet()),TestFixtures.call()).toCompletableFuture().join();
            var summary=((OperationResult.SessionGet)assertInstanceOf(ReceiptPayload.Completed.class,read.payload()).result()).session();
            assertEquals(workspace,summary.workspace().sessionWorkspaceRef());assertEquals(1,f.creates);
        }
    }
    @Test void missingSinkAndWorkspaceDenialAreProvenBeforeAnyCreationWrite() throws Exception {
        try(var f=new Fixture(false)) {assertInstanceOf(SessionCreation.NotStarted.class,f.failure(f.workspace(),false));assertEquals(0,f.creates);}
        try(var f=new Fixture(true)) {String workspace=f.workspace();f.mode="denied";assertInstanceOf(SessionCreation.NotStarted.class,f.failure(workspace,false));assertEquals(0,f.creates);}
        try(var f=new Fixture(true)) {String workspace=f.workspace();f.mode="catalog-down";assertInstanceOf(SessionCreation.NotStarted.class,f.failure(workspace,false));assertEquals(0,f.creates);}
    }
    @Test void temporaryAuthorizationFailureCannotTurnAnUncertainCreationIntoARejection() throws Exception {
        try(var f=new Fixture(true)) {
            String workspace=f.workspace();f.mode="lost";
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,false).code());
            f.mode="expired";var denied=f.failure(workspace,true);
            assertEquals(ChannelErrorCode.PERMISSION_DENIED,denied.code());assertFalse(denied instanceof SessionCreation.NotStarted);
            f.mode="ok";assertNotNull(f.create(workspace,true));assertEquals(1,f.creates);
        }
    }
    @Test void originalRequestIdentityMustBeEchoedBeforeCreationIsConfirmed() throws Exception {
        try(var f=new Fixture(true)) {
            String workspace=f.workspace();f.mode="wrong-key";
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,false).code());
            f.mode="ok";assertNotNull(f.create(workspace,true));assertEquals(1,f.creates);
        }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"immediate","recovered","rejected"})
    void liteCreationOnlyRegistersTheSessionProvenByTheOriginalReceipt(String outcome) throws Exception {
        try(var f=new Fixture(false)) {
            f.backend.liteInteractions=true;
            f.backend.handler(call->{
                if(call.path().endsWith("/sessions") && "GET".equals(call.method())) {
                    var list=Json.obj().put("backend_id","backend-1").put("resource_epoch",7);
                    list.set("sessions",Json.arr());
                    list.set("workspaces",Json.arr().add(Json.obj().put("workspace_id",WORKSPACE).put("label","Project")));
                    return TestBackend.Response.json(200,Json.write(list));
                }
                boolean post="POST".equals(call.method());
                if(!post && !call.path().equals(TestBackend.PREFIX+"/receipts/"+f.key))
                    return TestBackend.Response.status(404);
                if(post) { f.creates++;f.key=Json.text(Json.read(call.body()),"request_key"); }
                String state="rejected".equals(f.mode)?"rejected":"accepted";
                var receipt=Json.obj().put("request_id","create:"+f.key).put("action","session.create").put("owner","user-1")
                    .put("session_id","created-session").put("resource_epoch","wrong-epoch".equals(f.mode)?8:7).put("state",state);
                if("rejected".equals(state))
                    receipt.set("error",Json.obj().put("code","REQUEST_CONFLICT").put("message","Conflict").put("retryable",false));
                var result=Json.obj().put("request_key",post && !"immediate".equals(outcome)?"wrong-key":f.key).put("status",state).put("resource_epoch",7)
                    .put("session_id","wrong-session".equals(f.mode)?"another-session":"created-session");
                if(!post) result.put("action","session.create").put("principal","user-1");
                return TestBackend.Response.json(200,Json.write(result.set("receipt",receipt)));
            });
            String workspace=f.workspace();
            if("immediate".equals(outcome)) {
                assertNotNull(f.create(workspace,false));
            } else {
                assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,false).code());
                f.module.cutover().rollbackToV1(TestFixtures.SERVICE);
                for(String mismatch:java.util.List.of("wrong-session","wrong-epoch")) {
                    f.mode=mismatch;
                    assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,true).code());
                }
                assertNull(f.db.queryOne("SELECT target_ref FROM backend_session_creations WHERE request_key=?",r->r.getString(1),f.key));
                f.mode=outcome;
                if("rejected".equals(outcome)) assertEquals(ChannelErrorCode.REQUEST_CONFLICT,
                    assertInstanceOf(SessionCreation.NotStarted.class,f.failure(workspace,true)).code());
                else assertNotNull(f.create(workspace,true));
            }
            assertEquals(1,f.creates);
        }
    }
    @Test void recoveryIgnoresFailuresOnUnrelatedHosts() throws Exception {
        try(var f=new Fixture(true);var other=new TestBackend(call->TestBackend.Response.status(503))) {
            String workspace=f.workspace();f.mode="lost";
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,false).code());
            other.creation=true;
            f.module.registry().upsertService(new BackendService("other",TestFixtures.TENANT,TestFixtures.WORKSPACE,"Other",
                other.baseUrl(),AccessType.LOCAL,"cred-other",true));
            f.mode="ok";assertNotNull(f.create(workspace,true));assertEquals(1,f.creates);
            assertEquals(0,other.callCount());
        }
    }
    @Test void firstCreateUsesTheSelectedWorkspaceWhenAnotherHostIsDown() throws Exception {
        try(var f=new Fixture(true);var other=new TestBackend(call->TestBackend.Response.status(503))) {
            String workspace=f.workspace();
            other.creation=true;
            f.module.registry().upsertService(new BackendService("a-offline",TestFixtures.TENANT,TestFixtures.WORKSPACE,"Other",
                other.baseUrl(),AccessType.LOCAL,"cred-other",true));
            assertNotNull(f.create(workspace,false));assertEquals(1,f.creates);assertEquals(0,other.callCount());
        }
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void lostV1CreationUsesTheOriginalEndpointAfterCutover(boolean legacy) throws Exception {
        try(var f=new Fixture(true)) {
            var workspace=f.workspace();f.mode="lost";
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN,f.failure(workspace,false).code());
            if(legacy) f.db.update("UPDATE backend_session_creations SET protocol_mode=NULL WHERE request_key=?",f.key);
            f.backend.dualProtocol=true;f.backend.liteInteractions=true;
            f.module.cutover().cutoverToLite(TestFixtures.SERVICE);
            assertEquals(workspace,f.workspace());
            f.mode="ok";assertNotNull(f.create(workspace,true));assertEquals(1,f.creates);
            assertTrue(f.backend.calls().stream().anyMatch(c->"GET".equals(c.method()) && c.path().endsWith("/session-creations/"+f.key)));
            assertTrue(f.module.lite().isLiteEnabled(TestFixtures.SERVICE));
        }
    }
    @Test void explicitRollbackNegotiatesAndCachesV1Separately() throws Exception {
        try(var f=new Fixture(false)) {
            f.backend.dualProtocol=true;f.backend.liteInteractions=true;
            String workspace=f.workspace();
            assertTrue(f.module.lite().isLiteEnabled(TestFixtures.SERVICE));
            f.module.cutover().rollbackToV1(TestFixtures.SERVICE);
            assertEquals(workspace,f.workspace());
            assertTrue(f.module.lite().isRolledBackToV1(TestFixtures.SERVICE));
        }
    }
    @Test void explicitHostPreflightEvidenceAllowsADefinitiveRejection() throws Exception {
        try(var f=new Fixture(true)) {
            String workspace=f.workspace();f.mode="preflight-rejected";
            assertInstanceOf(SessionCreation.NotStarted.class,f.failure(workspace,false));assertEquals(1,f.creates);
        }
    }
    @Test void anExpiredCallCannotStartCreationAfterPreflight() throws Exception {
        try(var f=new Fixture(true)) {
            String workspace=f.workspace();var original=TestFixtures.call();
            var expired=new TrustedCall(original.tenantRef(),original.workspaceRef(),original.entryRef(),original.principalRef(),null,1,Instant.now().minusSeconds(1));
            var error=assertThrows(CompletionException.class,()->f.module.access().createSession(expired,"expired-original",workspace,"First",false).toCompletableFuture().join()).getCause();
            assertInstanceOf(SessionCreation.NotStarted.class,error);assertEquals(0,f.creates);
        }
    }
}
