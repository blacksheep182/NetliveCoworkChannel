package com.netlivecowork.channel.app;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.l3.*;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * 真实 Java Channel + 真实 Python Host 经 WSS 连接器隧道的端到端切流验收（非 HTTP 桩）：
 * 覆盖：能力协商、获准工作空间创建后立即可见与首轮输出分页补拉、超时后原键对账、
 * 游标过期缺口校准（不跳头）、单会话撤权即时拒绝、以及切流与回滚恢复。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class L3LiteRealWssCutoverE2ETest {

    private static final String SERVICE_REF = "svc-wss-e2e";
    private static final String SERVICE_TOKEN = "wss-e2e-service-token";

    private static Path SHARED_CRED_FILE;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws Exception {
        Path dir = Files.createTempDirectory("channel-wss-e2e");
        SHARED_CRED_FILE = dir.resolve("svc-token.txt");
        Files.writeString(SHARED_CRED_FILE, SERVICE_TOKEN, StandardCharsets.UTF_8);
        registry.add("channel.data-file", () -> dir.resolve("channel.db").toString());
        registry.add("channel.tenant-ref", () -> "tenant-wss");
        registry.add("channel.workspace-ref", () -> "ws-wss");
        registry.add("channel.admin-token", () -> "wss-admin-token");
        registry.add("channel.l3.sink-token", () -> "wss-sink-token");
        registry.add("channel.services[0].service-ref", () -> SERVICE_REF);
        registry.add("channel.services[0].label", () -> "WSS Host");
        registry.add("channel.services[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("channel.services[0].access-type", () -> "CONNECTOR");
        registry.add("channel.services[0].credential-ref", () -> "file:" + SHARED_CRED_FILE);
        registry.add("channel.services[0].enabled", () -> "true");
        registry.add("channel.services[0].device-ref", () -> "dev-wss-1");
        registry.add("channel.services[0].backend-id", () -> "backend-wss-e2e");
        registry.add("channel.services[0].client-id", () -> "client-wss");
        registry.add("channel.services[0].backend-tenant-id", () -> "tenant-wss");
        registry.add("channel.services[0].backend-workspace-id", () -> "ws-wss");
        registry.add("channel.services[0].adapter-id", () -> "w3-desktop-session");
    }

    @LocalServerPort
    private int port;

    @Autowired
    private ChannelRuntime runtime;

    @Test
    void realJavaChannelAndPythonHostOverWssCutoverAndRollback() throws Exception {
        Path pythonExe = Path.of("D:\\NCode\\Cowork\\NetliveCoworkPy-channel-v2.1\\.venv\\Scripts\\python.exe");
        Path harness = Path.of("D:\\NCode\\Cowork\\NetliveCoworkPy-channel-host-slim\\tests\\l3_lite_wss_harness.py");
        Path pySrc = Path.of("D:\\NCode\\Cowork\\NetliveCoworkPy-channel-host-slim\\src");
        Assumptions.assumeTrue(Files.exists(pythonExe) && Files.exists(harness), "Local Python venv & harness required");

        Path hostDataDir = Files.createTempDirectory("host-wss-data");
        Path allowedWs = Files.createTempDirectory("host-allowed-ws");
        Path credFile = hostDataDir.resolve("svc-token.txt");
        Files.writeString(credFile, SERVICE_TOKEN, StandardCharsets.UTF_8);

        // 1. Register connector service & issue real enrollment ticket
        BackendService svc = new BackendService(SERVICE_REF, "tenant-wss", "ws-wss", "WSS Host",
            "http://127.0.0.1:" + port, AccessType.CONNECTOR, "file:" + credFile, true, "dev-wss-1");
        runtime.l3().registry().upsertService(svc);
        var ticket = runtime.l3().devices().issue(new DeviceAccess.Authorization(
            "tenant-wss", "ws-wss", "enroll-req-1", SERVICE_REF, "dev-wss-1"));

        // 2. Launch real Python Host + DesktopConnector (zero SQLite!)
        Path basePython = Path.of("C:\\Users\\BlackSheep\\AppData\\Roaming\\uv\\python\\cpython-3.11-windows-x86_64-none\\python.exe");
        Path venvSite = Path.of("D:\\NCode\\Cowork\\NetliveCoworkPy-channel-v2.1\\.venv\\Lib\\site-packages");
        String execPython = Files.exists(basePython) ? basePython.toString() : pythonExe.toString();
        ProcessBuilder pb = new ProcessBuilder(execPython, "-u", harness.toString());
        pb.environment().put("PYTHONPATH", pySrc + ";" + venvSite);
        pb.environment().put("PYTHONUNBUFFERED", "1");
        pb.environment().put("PYTHONUTF8", "1");
        pb.environment().put("WSS_GATEWAY_URL", "http://127.0.0.1:" + port);
        pb.environment().put("WSS_SERVICE_REF", SERVICE_REF);
        pb.environment().put("WSS_ENROLL_TICKET", ticket.ticket());
        pb.environment().put("WSS_SERVICE_TOKEN", SERVICE_TOKEN);
        pb.environment().put("WSS_DATA_DIR", hostDataDir.toString());
        pb.environment().put("WSS_ALLOWED_WORKSPACE", allowedWs.toString());
        pb.redirectErrorStream(true);
        Process hostProc = pb.start();
        try {
            BufferedReader reader = new BufferedReader(new InputStreamReader(hostProc.getInputStream(), StandardCharsets.UTF_8));
            StringBuilder output = new StringBuilder();
            String readyLine = null;
            String line;
            while ((line = reader.readLine()) != null) {
                output.append(line).append('\n');
                if (line.trim().startsWith("{\"ready\":")) {
                    readyLine = line.trim();
                    break;
                }
            }
            if (readyLine == null) {
                hostProc.waitFor(2, TimeUnit.SECONDS);
                fail("Python WSS host exited (code=" + (hostProc.isAlive() ? "alive" : hostProc.exitValue()) + "). Output:\n" + output);
            }
            var ready = Json.read(readyLine);
            assertTrue(ready.path("ready").asBoolean(false), "Host not ready: " + readyLine);
            assertEquals("online", ready.path("connectorState").asText());
            int hostPort = ready.path("hostPort").asInt();

            // Verify ZERO SQLite database files created by Host!
            try (var files = Files.list(hostDataDir)) {
                assertTrue(files.noneMatch(p -> p.toString().endsWith(".db")), "Host must not create any SQLite .db file");
            }

            // 3. Cutover service to L3_LITE_V2
            runtime.l3().cutover().cutoverToLite(SERVICE_REF);
            assertTrue(runtime.l3().lite().isLiteEnabled(SERVICE_REF));

            // 4. Capabilities negotiation over real WSS tunnel
            var caps = runtime.l3().lite().capabilities(svc);
            assertEquals("local-single-user", caps.deploymentMode());
            assertTrue(caps.sessionCreate());
            assertTrue(caps.messageSubmit());
            assertFalse(caps.sessionResume());

            // 5. Create session in allowed workspace over real WSS -> immediately visible & first-turn output pullable
            var created = runtime.l3().lite().createSession(svc, "req-wss-create-1", allowedWs.toString(), "hello wss", "ses-wss-1");
            assertEquals("accepted", created.path("status").asText());
            assertEquals("ses-wss-1", created.path("session_id").asText());

            TargetRegistration target = new TargetRegistration("tgt-wss-1", "tenant-wss", "ws-wss", "user-1",
                SERVICE_REF, "ses-wss-1", 1L, "WSS Session", null, List.of("session.read", "message.submit"),
                TargetSummary.Availability.ONLINE, 1L, true);
            runtime.l3().registry().upsertTarget(target);

            // Session detail carries /facts fields over real WSS
            var detail = runtime.l3().lite().sessionDetail(svc, target);
            assertEquals("backend-wss-e2e", detail.backendId());
            assertEquals("user-1", detail.ownerSubject());
            assertEquals(1L, detail.resourceEpoch());

            // Pull first-turn output via bounded paginated /events over real WSS
            var pull = runtime.l3().lite().pullEventsPage(svc, target, 50, true);
            assertFalse(pull.cursorExpired());
            assertEquals(1, pull.ingestedCount());
            assertEquals("d:10", runtime.l3().cursors().load(SERVICE_REF, "ses-wss-1", 1L).committedCursor());

            // 6. Timeout on send -> receipt lookup over real WSS keeps unknown; confirmed create returns accepted
            var timeoutExc = assertThrows(ChannelContractException.class,
                () -> runtime.l3().lite().submitMessage(svc, "ses-wss-1", 1L, "req-wss-timeout-1", "__SIMULATE_TIMEOUT__"));
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN, timeoutExc.code());
            assertTrue(runtime.l3().lite().lookupReceipt(svc, "req-wss-timeout-1", "message.submit", "user-1", "ses-wss-1", 1L).isUnknown());
            assertTrue(runtime.l3().lite().lookupReceipt(svc, "req-wss-create-1", "session.create", "user-1", "ses-wss-1", 1L).isAccepted());

            // 7. CURSOR_EXPIRED over real WSS records gap & enters calibration WITHOUT jumping cursor
            HttpClient http = HttpClient.newHttpClient();
            http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + hostPort + "/_test/expire/ses-wss-1/d:50"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.discarding());
            var expired = runtime.l3().lite().pullEventsPage(svc, target, 50, true);
            assertTrue(expired.cursorExpired());
            var cursorState = runtime.l3().cursors().load(SERVICE_REF, "ses-wss-1", 1L);
            assertTrue(cursorState.needsCalibration());
            assertEquals("d:10", cursorState.committedCursor());

            // 8. Single-session revoke on Host immediately denies over WSS while workspace stays allowed
            http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + hostPort + "/_test/revoke/ses-wss-1"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.discarding());
            var denied = assertThrows(ChannelContractException.class, () -> runtime.l3().lite().sessionDetail(svc, target));
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, denied.code());

            // 9. Instant rollback to L3_V1
            runtime.l3().cutover().rollbackToV1(SERVICE_REF);
            assertFalse(runtime.l3().lite().isLiteEnabled(SERVICE_REF));
        } finally {
            hostProc.destroyForcibly();
            hostProc.waitFor(5, TimeUnit.SECONDS);
        }
    }
}
