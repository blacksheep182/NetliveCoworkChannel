package com.netlivecowork.channel.app;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** 进程装配冒烟测试：上下文可启动、管理端鉴权生效、Adapter 目录可读。 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ChannelApplicationTest {

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws Exception {
        Path dataFile = Files.createTempDirectory("channel-app-test").resolve("channel.db");
        registry.add("channel.data-file", dataFile::toString);
        registry.add("channel.admin-token", () -> "test-admin-token");
        registry.add("channel.l3.sink-token", () -> "test-sink-token");
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ChannelProperties properties;

    @Test
    void healthIsOpenAndManagementRequiresAdminToken() {
        assertEquals(HttpStatus.OK, rest.getForEntity("/health", String.class).getStatusCode());
        assertEquals(false, properties.autoProvisionIdentities());

        ResponseEntity<String> unauthorized = rest.getForEntity("/api/v1/channel/adapters", String.class);
        assertEquals(HttpStatus.UNAUTHORIZED, unauthorized.getStatusCode());

        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth("test-admin-token");
        ResponseEntity<String> authorized = rest.exchange("/api/v1/channel/adapters", HttpMethod.GET,
            new HttpEntity<>(headers), String.class);
        assertEquals(HttpStatus.OK, authorized.getStatusCode());
        assertTrue(authorized.getBody().contains("web"));
        assertTrue(authorized.getBody().contains("fake"));
        assertEquals(false, authorized.getBody().contains("weixin"));
        assertEquals(false, authorized.getBody().contains("\"qq\""));
    }

    @Test
    void removedGrantEndpointReturnsNotFound() {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth("test-admin-token");
        ResponseEntity<String> response = rest.exchange("/api/v1/channel/grants/unknown", HttpMethod.GET,
            new HttpEntity<>(headers), String.class);
        assertEquals(HttpStatus.NOT_FOUND, response.getStatusCode());
    }

    @Test
    void managementEntriesRedactWebTokensAndRejectOversizedBodies() {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth("test-admin-token");
        headers.set(HttpHeaders.CONTENT_TYPE, "application/json");
        String createBody = """
            {"entryRef":"web-redact-test","name":"Web","adapterType":"web","enabled":false,
             "settings":{"users":{"alice":"super-secret-web-token-12345"}}}
            """;
        ResponseEntity<String> created = rest.exchange("/api/v1/channel/entries", HttpMethod.POST,
            new HttpEntity<>(createBody, headers), String.class);
        assertEquals(HttpStatus.OK, created.getStatusCode());
        assertEquals(false, created.getBody().contains("super-secret-web-token-12345"));
        assertTrue(created.getBody().contains("[REDACTED]"));

        ResponseEntity<String> listed = rest.exchange("/api/v1/channel/entries", HttpMethod.GET,
            new HttpEntity<>(headers), String.class);
        assertEquals(HttpStatus.OK, listed.getStatusCode());
        assertEquals(false, listed.getBody().contains("super-secret-web-token-12345"));

        // Unauthenticated L3 event callback is rejected with 401 before parsing/buffering.
        HttpHeaders eventHeaders = new HttpHeaders();
        eventHeaders.set(HttpHeaders.CONTENT_TYPE, "application/json");
        eventHeaders.set("X-Event-Sink-Ref", "l3-sink-1");
        eventHeaders.set("X-Backend-Resource-Epoch", "1");
        eventHeaders.set("X-Event-Sink-Revision", "1");
        ResponseEntity<String> unauthEvent = rest.exchange("/api/v1/l3/events", HttpMethod.POST,
            new HttpEntity<>("{}", eventHeaders), String.class);
        assertEquals(HttpStatus.UNAUTHORIZED, unauthEvent.getStatusCode());

        // Oversized request body is rejected with 413 by RequestSizeLimitFilter.
        String huge = "{\"pad\":\"" + "x".repeat(1_050_000) + "\"}";
        ResponseEntity<String> tooLarge = rest.exchange("/api/v1/l3/events", HttpMethod.POST,
            new HttpEntity<>(huge, eventHeaders), String.class);
        assertEquals(HttpStatus.PAYLOAD_TOO_LARGE, tooLarge.getStatusCode());
    }
}
