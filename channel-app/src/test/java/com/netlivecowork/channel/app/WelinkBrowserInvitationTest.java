package com.netlivecowork.channel.app;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.SessionAccess;
import com.netlivecowork.channel.contract.adapter.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.AdapterCatalog;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterFactory;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterInstance;
import com.netlivecowork.channel.l2.L2Module;
import com.netlivecowork.channel.l2.L2Settings;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import jakarta.servlet.http.Cookie;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.util.UriComponentsBuilder;

/** Real invitation storage and WeLink adapter with the external W3 provider and holder login simulated. */
class WelinkBrowserInvitationTest {
    private static final String ENTRY = "welink-browser";
    private static final String ROOM = "invitation-room";
    private static final String SERVICE = "owner-service";
    private static final String PERMISSION = "ep-" + "a".repeat(32);
    private static final String CALLBACK = "http://127.0.0.1:17927" + WelinkBrowserLogin.CALLBACK;
    private static final String PROOF = "fixture-alice-proof";
    private static final String BEARER = "Bearer fixture-service";
    @TempDir Path directory;

    @Test void invitationRequiresTheRightBrowserAndW3AndWeLinkAccounts() throws Exception {
        var exchanges = new AtomicInteger();
        var provider = mockW3(exchanges);
        provider.start();
        var configuration = new WelinkBrowserLogin("http://127.0.0.1:" + provider.getAddress().getPort(),
            CALLBACK, "invitation-fixture", "fixture-only");
        var clock = Clock.systemUTC();
        try (var db = Db.file(directory.resolve("invitations.db"));
             var l2 = new L2Module(db, clock, L2Settings.standalone("tenant", "workspace"),
                 catalog(), mock(BackendAccessPort.class), null)) {
            String group = seedGroup(db, clock);
            l2.start();
            var runtime = mock(ChannelRuntime.class);
            when(runtime.l2()).thenReturn(l2);
            when(runtime.groupInvitationPrincipal(SERVICE, "bob")).thenReturn("user-bob");
            when(runtime.coworkManager(SERVICE, BEARER, PROOF))
                .thenReturn(new SessionAccess.Manager("user-alice", "manager", Instant.now().plusSeconds(60), "w3", "alice"));
            var channel = MockMvcBuilders.standaloneSetup(new WelinkInvitationController(runtime, configuration),
                new CoworkSessionAccessController(runtime, configuration)).build();
            var issued = channel.perform(post("/api/v1/cowork/session-access/{service}/group-access/groups/{group}/invitations", SERVICE, group)
                .header("Authorization", BEARER).header("X-Cowork-Delegation", PROOF)
                .contentType(MediaType.APPLICATION_JSON).content("""
                    {"account":"bob-welink","subject":"bob","canSubmit":true,"canApprove":false}
                    """)).andExpect(status().isOk()).andExpect(header().string("Cache-Control", "no-store"))
                .andReturn().getResponse();
            var invite = Json.read(issued.getContentAsString());
            var link = URI.create(invite.path("invitationUrl").asText());
            assertEquals(WelinkBrowserLogin.PAGE, link.getPath());
            assertEquals("invite=" + invite.path("invitation").asText(), link.getFragment());
            channel.perform(get(link.getPath())).andExpect(status().isOk()).andExpect(header().string("Referrer-Policy", "no-referrer"));

            var wrongUser = start(channel, link);
            var browserCallback = signIn(wrongUser, "charlie");
            channel.perform(get(browserCallback.getPath()).queryParam("state", query(browserCallback, "state"))
                .queryParam("code", query(browserCallback, "code"))).andExpect(status().isForbidden());
            assertEquals(0, exchanges.get());
            var rejected = finish(channel, browserCallback, wrongUser.cookie(), 403);
            assertFalse(rejected.contains("/group-join"));

            var correct = start(channel, link);
            var success = finish(channel, signIn(correct, "bob"), correct.cookie(), 200);
            var code = Pattern.compile("/group-join ([a-z0-9]{20})").matcher(success);
            assertTrue(code.find());
            String command = code.group();
            assertEquals(2, exchanges.get());
            finish(channel, signIn(correct, "bob"), correct.cookie(), 403);
            assertEquals(2, exchanges.get(), "Replay must be stopped before contacting W3");

            var adapter = assertInstanceOf(BridgeRuntimeAdapterInstance.class, l2.connections().instance(ENTRY));
            assertFalse(groupMessage(adapter, ROOM, "charlie-welink", command).contains("已确认群成员身份"));
            assertFalse(groupMessage(adapter, "other-room", "bob-welink", command).contains("已确认群成员身份"));
            assertTrue(groupMessage(adapter, ROOM, "bob-welink", command).contains("已确认群成员身份"));
            assertFalse(groupMessage(adapter, ROOM, "bob-welink", command).contains("已确认群成员身份"));
            var member = db.queryOne("""
                SELECT w3_subject,can_submit,can_approve FROM l2_welink_group_members WHERE group_ref=? AND account='bob-welink'
                """, row -> List.of(row.getString(1), row.getString(2), row.getString(3)), group);
            assertEquals(List.of("bob", "1", "0"), member);
            assertFalse(l2.welinkGroupAccess(runtime.coworkManager(SERVICE, BEARER, PROOF), SERVICE)
                .path("groups").get(0).path("disclosureActive").asBoolean());
            long operations = db.queryOne("SELECT COUNT(*) FROM l2_inbox_operations", row -> row.getLong(1));
            assertEquals(0L, operations);
        } finally {
            provider.stop(0);
        }
    }

    private static String seedGroup(Db db, Clock clock) {
        String group = "wg-" + Digests.sha256(Json.write(Json.arr().add("tenant").add("workspace").add(ENTRY).add(1).add(ROOM)));
        var entry = new EntryConfig("tenant", "workspace", ENTRY, "WeLink", "bridgeruntime", 1, 1, 1, true,
            Json.obj().put("groupChatEnabled", true), Map.of(), null, "host/" + SERVICE + "/" + PERMISSION);
        new EntryRepository(db, clock).save(entry, "welink:" + ENTRY);
        db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
            VALUES('MANAGED_ENTRY',?,'user-alice','welink',1,?,?,NULL)
            """, SERVICE, PERMISSION, Json.write(Json.obj().put("entryRef", ENTRY).put("permissionRef", PERMISSION).put("relayToken", "fixture")));
        db.update("""
            INSERT INTO l2_welink_groups(group_ref,tenant_ref,workspace_ref,entry_ref,account_epoch,platform_group_id,
              owner_ref,owner_account,revision) VALUES(?,'tenant','workspace',?,1,?,'user-alice','alice-welink',1)
            """, group, ENTRY, ROOM);
        return group;
    }

    private static AdapterCatalog catalog() {
        var factory = new BridgeRuntimeAdapterFactory();
        return new AdapterCatalog() {
            @Override public List<AdapterDescriptor> descriptors() { return List.of(factory.describe()); }
            @Override public AdapterFactory factory(String type) { return factory; }
            @Override public AdapterDescriptor descriptor(String type) { return factory.describe(); }
        };
    }

    private static HttpServer mockW3(AtomicInteger exchanges) throws IOException {
        var provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext("/saaslogin1/oauth2/authorize", request -> {
            URI query = request.getRequestURI();
            if (!"invitation-fixture".equals(query(query, "client_id")) || !CALLBACK.equals(query(query, "redirect_uri"))
                || !"code".equals(query(query, "response_type"))) {
                respond(request, 400, Json.obj());
                return;
            }
            String subject = request.getRequestHeaders().getFirst("X-Simulated-W3-User");
            request.getResponseHeaders().add("Location", CALLBACK + "?state=" + query(query, "state") + "&code=code-" + subject);
            request.sendResponseHeaders(302, -1);
            request.close();
        });
        provider.createContext("/saaslogin1/oauth2/accesstoken", request -> {
            var body = Json.read(new String(request.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            if (!"POST".equals(request.getRequestMethod()) || !"fixture-only".equals(body.path("client_secret").asText())
                || !CALLBACK.equals(body.path("redirect_uri").asText())) {
                respond(request, 403, Json.obj());
                return;
            }
            exchanges.incrementAndGet();
            respond(request, 200, Json.obj().put("accessToken", body.path("code").asText()));
        });
        provider.createContext("/saaslogin1/oauth2/userinfo", request -> {
            String token = query(request.getRequestURI(), "access_token");
            if (token == null || !token.startsWith("code-")) respond(request, 401, Json.obj());
            else respond(request, 200, Json.obj().put("uid", token.substring(5)));
        });
        return provider;
    }

    private static void respond(HttpExchange request, int status, ObjectNode body) throws IOException {
        byte[] bytes = Json.write(body).getBytes(StandardCharsets.UTF_8);
        request.sendResponseHeaders(status, bytes.length);
        try (var output = request.getResponseBody()) { output.write(bytes); }
    }

    private record Browser(URI authorization, Cookie cookie) {}

    private static Browser start(MockMvc channel, URI link) throws Exception {
        var result = channel.perform(post(WelinkBrowserLogin.START).contentType(MediaType.APPLICATION_JSON)
            .content(Json.write(Json.obj().put("invitation", link.getFragment().substring("invite=".length())))))
            .andExpect(status().isOk()).andExpect(header().string("Cache-Control", "no-store")).andReturn().getResponse();
        String cookie = result.getHeader(HttpHeaders.SET_COOKIE);
        assertNotNull(cookie);
        assertTrue(cookie.contains("HttpOnly") && cookie.contains("SameSite=Lax"));
        String[] binding = cookie.split(";", 2)[0].split("=", 2);
        return new Browser(URI.create(Json.read(result.getContentAsString()).path("authorizationUrl").asText()),
            new Cookie(binding[0], binding[1]));
    }

    private static URI signIn(Browser browser, String subject) throws Exception {
        try (var http = HttpClient.newHttpClient()) {
            var response = http.send(HttpRequest.newBuilder(browser.authorization()).header("X-Simulated-W3-User", subject)
                .GET().build(), HttpResponse.BodyHandlers.discarding());
            assertEquals(302, response.statusCode());
            return URI.create(response.headers().firstValue("Location").orElseThrow());
        }
    }

    private static String finish(MockMvc channel, URI callback, Cookie browser, int status) throws Exception {
        return channel.perform(get(callback.getPath()).queryParam("state", query(callback, "state"))
            .queryParam("code", query(callback, "code")).cookie(browser)).andExpect(status().is(status))
            .andExpect(header().string("Cache-Control", "no-store")).andReturn().getResponse().getContentAsString();
    }

    private static String query(URI uri, String parameter) {
        var encoded = UriComponentsBuilder.fromUri(uri).build().getQueryParams().getFirst(parameter);
        return encoded == null ? null : java.net.URLDecoder.decode(encoded, StandardCharsets.UTF_8);
    }

    private static String groupMessage(BridgeRuntimeAdapterInstance adapter, String group, String account, String text) {
        var input = Json.obj().put("runId", "run-" + account).put("toolSessionId", "session-" + group).put("text", text);
        input.putObject("context").put("sendUserAccount", account).put("assistantAccount", "assistant");
        var ext = input.putObject("extParameters");
        ext.putObject("platformExtParam").put("businessSessionDomain", "im").put("businessSessionType", "group")
            .put("businessSessionId", group);
        ext.putObject("businessExtParam").put("imGroupId", group).put("businessMessageId", "message-" + account)
            .putArray("atList").add("assistant");
        return adapter.handleProviderRequest("provider.runMessage", input).toString();
    }
}
