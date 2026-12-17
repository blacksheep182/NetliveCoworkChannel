package com.netlivecowork.channel.app;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.l3.BackendCallBinding;
import com.netlivecowork.channel.l3.BackendService;
import com.netlivecowork.channel.l3.TargetRegistration;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.MockHttpServletRequest;

class CloudUnifiedControlPlaneTest {

    @TempDir
    Path temporary;

    @Test
    void l3HintEndpointAuthenticatesAndDispatchesEventsAndCompletion() throws Exception {
        ChannelRuntime runtime = mock(ChannelRuntime.class, RETURNS_DEEP_STUBS);
        L3EventController controller = new L3EventController(runtime);

        doThrow(new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "invalid hint signature"))
            .when(runtime).verifyCloudHint("bad-jws", "svc-cloud", "ses-cloud-1", "events");
        doNothing().when(runtime).verifyCloudHint("valid-hint-jws", "svc-cloud", "ses-cloud-1", "events");
        doNothing().when(runtime).verifyCloudHint("valid-hint-jws", "svc-cloud", "ses-cloud-1", "completion");
        when(runtime.l3().registry().targetBySession("svc-cloud", "ses-cloud-1")).thenReturn(
            new TargetRegistration("tgt-cloud-1", "t", "w", "user-alice", "svc-cloud", "ses-cloud-1",
                1L, "Cloud", null, List.of("session.read"), TargetSummary.Availability.ONLINE, 1L, true));

        var badReq = new MockHttpServletRequest("POST", "/api/v1/l3/hints");
        badReq.setContent("{\"serviceRef\":\"svc-cloud\",\"sessionId\":\"ses-cloud-1\",\"kind\":\"events\"}".getBytes(StandardCharsets.UTF_8));
        assertEquals(401, controller.hint("bad-jws", badReq).getStatusCode().value());

        var eventsReq = new MockHttpServletRequest("POST", "/api/v1/l3/hints");
        eventsReq.setContent("{\"serviceRef\":\"svc-cloud\",\"sessionId\":\"ses-cloud-1\",\"kind\":\"events\"}".getBytes(StandardCharsets.UTF_8));
        assertEquals(202, controller.hint("valid-hint-jws", eventsReq).getStatusCode().value());
        verify(runtime.l3()).onSessionEventHint("svc-cloud", "ses-cloud-1");

        var completionReq = new MockHttpServletRequest("POST", "/api/v1/l3/hints");
        completionReq.setContent("{\"serviceRef\":\"svc-cloud\",\"sessionId\":\"ses-cloud-1\",\"kind\":\"completion\"}".getBytes(StandardCharsets.UTF_8));
        assertEquals(202, controller.hint("valid-hint-jws", completionReq).getStatusCode().value());
        verify(runtime.l2()).notifySessionCompleted("tgt-cloud-1");
    }

    @Test
    void cloudDelegationKeyringVerifiesSignedHintsSupportsRotationAndEnforcesIsolation() {
        String k1 = "cloud-delegation-test-secret-key-v1-0123456789", k2 = "cloud-delegation-test-secret-key-v2-9876543210";
        String jwtSecret = "substrate-jwt-secret-distinct-from-channel-key-01234";
        assertThrows(IllegalArgumentException.class, () -> CloudDelegationKeyring.parse("k1:" + jwtSecret, null, jwtSecret));
        assertThrows(IllegalArgumentException.class, () -> CloudDelegationKeyring.parse("k1:short-secret", null, jwtSecret));

        Clock clock = Clock.systemUTC();
        var oldRing = CloudDelegationKeyring.parse("k1:" + k1, null, jwtSecret);
        var dual = CloudDelegationKeyring.parse("k2:" + k2 + ",k1:" + k1, null, jwtSecret);
        var newRing = CloudDelegationKeyring.parse("k2:" + k2, null, jwtSecret);
        long now = clock.instant().getEpochSecond();
        var payload = Json.obj().put("iss", CloudDelegationKeyring.HINT_ISS).put("service_ref", "svc-cloud")
            .put("session_id", "ses-cloud-1").put("kind", "completion").put("iat", now).put("exp", now + 45);
        String h1 = oldRing.signJws(payload, CloudDelegationKeyring.HINT_TYP);
        String h2 = dual.signJws(payload, CloudDelegationKeyring.HINT_TYP);

        assertDoesNotThrow(() -> dual.verifyHint(h1, "svc-cloud", "ses-cloud-1", "completion", clock));
        assertDoesNotThrow(() -> dual.verifyHint(h2, "svc-cloud", "ses-cloud-1", "completion", clock));
        assertThrows(ChannelContractException.class, () -> dual.verifyHint(h2, "svc-cloud", "ses-other", "completion", clock));
        assertThrows(ChannelContractException.class, () -> dual.verifyHint(dual.signJws(payload, CloudDelegationKeyring.DELEGATION_TYP), "svc-cloud", "ses-cloud-1", "completion", clock));
        assertThrows(ChannelContractException.class, () -> newRing.verifyHint(h1, "svc-cloud", "ses-cloud-1", "completion", clock));
        assertDoesNotThrow(() -> newRing.verifyHint(h2, "svc-cloud", "ses-cloud-1", "completion", clock));
    }

    @Test
    void cloudIdentityResolverSignsShortLivedHmacAndGuardsSurrogateHijack() {
        var cloudSvc = new ChannelProperties.Service(
            "svc-cloud", "Cloud", "http://127.0.0.1:8000", "CLOUD", null, true,
            "cloud-backend", "cli-cloud", "default", "cloud", "w3-cloud-lite", List.of(), null);
        var desktopSvc = new ChannelProperties.Service(
            "svc-desktop", "Desktop", "", "CONNECTOR", "literal:desk-tok", true,
            "desktop-backend", "cli-desk", "tenant-local", "workspace-local", "w3-desktop-session",
            List.of(new ChannelProperties.Principal("user-alice", "w3", "alice", "desktop-runtime")), "dev-1");
        var props = new ChannelProperties(
            "admin-tok", temporary.resolve("id.db").toString(), "t", "w", false, null, null,
            List.of(cloudSvc, desktopSvc), List.of(), List.of(), List.of(), null);

        String key2 = "cloud-delegation-test-secret-key-v2-9876543210";
        String key1 = "cloud-delegation-test-secret-key-v1-0123456789";
        var resolver = new W3BackendIdentityResolver(props, ref -> switch (ref) {
            case "env:NLC_CHANNEL_DELEGATION_KEYS" -> "k2:" + key2 + ",k1:" + key1;
            default -> throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "missing " + ref);
        }, Clock.systemUTC());
        resolver.rememberCloudSubject("user-alice", "sur-alice-001");
        assertThrows(ChannelContractException.class, () -> resolver.rememberCloudSubject("user-bob", "sur-alice-001"));
        assertEquals("user-alice", resolver.principalRef("svc-cloud", "w3", "sur-alice-001"));

        TrustedCall alice = new TrustedCall("t", "w", "entry-1", "user-alice", "auth-1", 1, Instant.now().plusSeconds(60));
        var delegation = resolver.obtain(alice,
            new BackendCallBinding("cloud-backend", "cli-cloud", "default", "cloud",
                null, 1L, "session.read", "GET", "/api/v1/channel/v1/sessions",
                com.netlivecowork.channel.l3.ProtocolJson.digest(Json.obj()), null));
        assertNotNull(delegation);
        assertEquals("sur-alice-001", delegation.subject());
        String[] parts = delegation.protectedProof().split("\\.", -1);
        assertEquals(3, parts.length, "Cloud delegation must be a compact 3-part JWS");
        JsonNode header = Json.read(new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8));
        JsonNode claims = Json.read(new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8));
        assertEquals("HS256", header.path("alg").asText());
        assertEquals(CloudDelegationKeyring.DELEGATION_TYP, header.path("typ").asText());
        assertEquals("k2", header.path("kid").asText());
        assertEquals(CloudDelegationKeyring.DELEGATION_ISS, claims.path("iss").asText());
        assertEquals("sur-alice-001", claims.path("sub").asText());
        assertEquals("channel:read", claims.path("scope").asText());
        assertEquals("session.read", claims.path("action").asText());
        assertEquals("GET", claims.path("http_method").asText());
        assertEquals("/api/v1/channel/v1/sessions", claims.path("http_path").asText());
        assertTrue(claims.path("exp").asLong() > claims.path("iat").asLong());

        // Write action gets channel:write scope
        var writeDelegation = resolver.obtain(alice,
            new BackendCallBinding("cloud-backend", "cli-cloud", "default", "cloud",
                "ses-1", 1L, "message.submit", "POST", "/api/v1/channel/v1/sessions/ses-1/messages",
                com.netlivecowork.channel.l3.ProtocolJson.digest(Json.obj()), null));
        assertNotNull(writeDelegation);
        JsonNode writeClaims = Json.read(new String(Base64.getUrlDecoder().decode(writeDelegation.protectedProof().split("\\.")[1]), StandardCharsets.UTF_8));
        assertEquals("channel:write", writeClaims.path("scope").asText());

        // Userless capabilities probe gets sub=null, action=capabilities.read, scope=channel:read
        var capDelegation = resolver.capabilitiesDelegation("svc-cloud", "/api/v1/channel/v1/capabilities");
        assertNotNull(capDelegation);
        JsonNode capClaims = Json.read(new String(Base64.getUrlDecoder().decode(capDelegation.protectedProof().split("\\.")[1]), StandardCharsets.UTF_8));
        assertTrue(capClaims.path("sub").isNull());
        assertEquals("capabilities.read", capClaims.path("action").asText());
        assertEquals("channel:read", capClaims.path("scope").asText());

        // Desktop lite restart resilience: even without verified in-memory desktop-runtime proof, catalogIdentity resolves
        var desktopIdentity = resolver.catalogIdentity(alice, "svc-desktop");
        assertNotNull(desktopIdentity);
        assertEquals("alice", desktopIdentity.subject());
    }

    @Test
    void controllerExposesCloudMetadataDegradedSourcesAndSavesMixedLocalCloudAccess() {
        ChannelRuntime runtime = mock(ChannelRuntime.class, RETURNS_DEEP_STUBS);
        CoworkSessionAccessController controller = new CoworkSessionAccessController(runtime, mock(WelinkBrowserLogin.class));
        var manager = new SessionAccess.Manager("user-alice", "auth-1", Instant.now().plusSeconds(60), "w3", "alice");
        when(runtime.coworkManager("svc-desktop-a", "Bearer tok", "proof-1")).thenReturn(manager);

        var localItem = new SessionAccess.Item("tgt-local-1", "Local Session", "Repo", "idle", true, "ws-local-ref", "local");
        var cloudItem = new SessionAccess.Item("tgt-cloud-1", "Cloud Session", "云端工作空间", "idle", true, "ws-cloud-ref", "cloud");
        var degraded = List.of(new SessionAccess.DegradedSource("local", "svc-desktop-offline", "offline"));
        var view = new SessionAccess.View(5, "user-alice", List.of(localItem, cloudItem), degraded);

        when(runtime.l2().getSessionAccess(manager)).thenReturn(view);
        when(runtime.l2().hostEntrySessions(manager)).thenReturn(view);
        when(runtime.l2().hostEntryWorkspaces(manager, null)).thenReturn(List.of(
            new SessionWorkspace("ws-local-ref", "Repo", true, "local"),
            new SessionWorkspace("ws-cloud-ref", "云端工作空间", true, "cloud")));
        when(runtime.l2().personalAccessGeneration(eq(manager), anyString(), anyBoolean())).thenReturn(1L);
        when(runtime.l2().groupSession(anyString())).thenReturn(false);
        when(runtime.l3().registry().target("tgt-local-1")).thenReturn(
            new TargetRegistration("tgt-local-1", "t", "w", "user-alice", "svc-desktop-a", "ses-l1",
                1L, "Local", null, List.of("session.read"), TargetSummary.Availability.ONLINE, 1L, true));
        when(runtime.l3().registry().target("tgt-cloud-1")).thenReturn(
            new TargetRegistration("tgt-cloud-1", "t", "w", "user-alice", "svc-cloud", "ses-c1",
                1L, "Cloud", null, List.of("session.read"), TargetSummary.Availability.ONLINE, 1L, true));
        var selObj = Json.obj().put("revision", 2);
        selObj.set("sessionIds", Json.arr().add("tgt-cloud-1"));
        selObj.set("workspaceRefs", Json.arr().add("ws-cloud-ref"));
        selObj.set("channelGenerations", Json.obj().put("tgt-cloud-1", 1L));
        selObj.set("suspendedWorkspaceRefs", Json.arr());
        when(runtime.l2().managedEntrySelection(manager, "svc-desktop-a", "welink")).thenReturn(selObj);
        when(runtime.l2().saveManagedEntrySelection(eq(manager), eq("svc-desktop-a"), eq("welink"),
            eq("req-mix-1"), eq(2L), eq(List.of("tgt-local-1", "tgt-cloud-1")),
            eq(List.of("ws-local-ref", "ws-cloud-ref")), anyMap()))
            .thenReturn(Json.obj().put("requestId", "req-mix-1").put("revision", 3));
        when(runtime.l2().createCompletionSubscription(manager, "svc-desktop-a", "welink", "tgt-cloud-1", 1L, "req-sub-cloud"))
            .thenReturn(Json.obj().put("subscriptionRef", "sub-1").put("targetRef", "tgt-cloud-1").put("state", "active"));

        var getRes = controller.get("svc-desktop-a", "Bearer tok", "proof-1");
        assertEquals(200, getRes.getStatusCode().value());
        assertEquals("cloud", getRes.getBody().path("items").get(1).path("location").asText());
        assertEquals("ws-cloud-ref", getRes.getBody().path("items").get(1).path("workspaceRef").asText());
        assertEquals(1, getRes.getBody().path("degradedSources").size());

        var entryAccessRes = controller.getManagedEntryAccess("svc-desktop-a", "welink", "Bearer tok", "proof-1", null);
        assertEquals(200, entryAccessRes.getStatusCode().value());
        assertEquals(2, entryAccessRes.getBody().path("items").size());
        assertEquals(2, entryAccessRes.getBody().path("workspaces").size());
        assertEquals("cloud", entryAccessRes.getBody().path("workspaces").get(1).path("location").asText());
        assertEquals(1, entryAccessRes.getBody().path("degradedSources").size());

        var saveBody = Json.obj().put("requestId", "req-mix-1").put("expectedRevision", 2);
        saveBody.putArray("sessionIds").add("tgt-local-1").add("tgt-cloud-1");
        saveBody.putArray("workspaceRefs").add("ws-local-ref").add("ws-cloud-ref");
        var saveRes = controller.saveManagedEntryAccess("svc-desktop-a", "welink", "Bearer tok", "proof-1", null, saveBody);
        assertEquals(200, saveRes.getStatusCode().value());

        // Subscription creation for cloud target succeeds from desktop control path
        var subBody = Json.obj().put("requestId", "req-sub-cloud").put("targetRef", "tgt-cloud-1").put("entryKind", "welink");
        var subRes = controller.createCompletionSubscription("svc-desktop-a", "Bearer tok", "proof-1", null, subBody);
        assertEquals(200, subRes.getStatusCode().value());
        assertEquals("tgt-cloud-1", subRes.getBody().path("targetRef").asText());
    }

    @Test
    void preferencesEndpointReadsSavesAndValidatesLocale() {
        ChannelRuntime runtime = mock(ChannelRuntime.class, RETURNS_DEEP_STUBS);
        CoworkSessionAccessController controller = new CoworkSessionAccessController(runtime, mock(WelinkBrowserLogin.class));
        var manager = new SessionAccess.Manager("user-alice", "auth-1", Instant.now().plusSeconds(60), "w3", "alice");
        when(runtime.coworkManager("svc-desktop-a", "Bearer tok", "proof-1")).thenReturn(manager);
        when(runtime.l2().userLocale("user-alice")).thenReturn(ChannelLocale.ZH);
        when(runtime.l2().setUserLocale("user-alice", ChannelLocale.EN)).thenReturn(ChannelLocale.EN);

        var getRes = controller.getPreferences("svc-desktop-a", "Bearer tok", "proof-1", null);
        assertEquals(200, getRes.getStatusCode().value());
        assertEquals("zh", getRes.getBody().path("locale").asText());

        var saveRes = controller.savePreferences("svc-desktop-a", "Bearer tok", "proof-1", null,
            Json.obj().put("locale", "en-US"));
        assertEquals(200, saveRes.getStatusCode().value());
        assertEquals("en", saveRes.getBody().path("locale").asText());

        var invalidRes = controller.savePreferences("svc-desktop-a", "Bearer tok", "proof-1", null,
            Json.obj().put("locale", "fr"));
        assertEquals(400, invalidRes.getStatusCode().value());
        assertEquals("INVALID_ARGUMENT", invalidRes.getBody().path("error").path("code").asText());
    }
}
