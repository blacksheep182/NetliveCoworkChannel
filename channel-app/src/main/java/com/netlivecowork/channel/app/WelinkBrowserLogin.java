package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.json.Json;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.util.UriComponentsBuilder;

/** Invitation-only W3 authorization-code client. It never installs a CoWork desktop login. */
@Component
final class WelinkBrowserLogin {
    static final String PAGE = "/welink/invite";
    static final String START = "/api/v1/welink/group-invitations/browser/start";
    static final String CALLBACK = "/api/v1/welink/group-invitations/browser/callback";
    private static final Set<String> LOOPBACK = Set.of("127.0.0.1", "localhost", "[::1]");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private final URI provider;
    private final URI callback;
    private final String clientId;
    private final String clientSecret;
    private final HttpClient http;

    WelinkBrowserLogin(
            @Value("${CHANNEL_WELINK_W3_BASE_URL:https://uniportal.huawei.com}") String provider,
            @Value("${CHANNEL_WELINK_W3_CALLBACK_URL:}") String callback,
            @Value("${CHANNEL_WELINK_W3_CLIENT_ID:}") String clientId,
            @Value("${CHANNEL_WELINK_W3_CLIENT_SECRET:}") String clientSecret) {
        this.provider = uri(provider);
        this.callback = uri(callback);
        this.clientId = clientId;
        this.clientSecret = clientSecret;
        this.http = HttpClient.newBuilder().connectTimeout(TIMEOUT).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    boolean configured() {
        return !clientId.isBlank() && !clientSecret.isBlank() && provider != null && callback != null
            && ("".equals(provider.getPath()) || "/".equals(provider.getPath()))
            && CALLBACK.equals(callback.getPath())
            && (!"http".equalsIgnoreCase(provider.getScheme()) || LOOPBACK.contains(callback.getHost()));
    }

    boolean secureCookie() {
        return "https".equalsIgnoreCase(callback.getScheme());
    }

    String invitationUrl(String invitation) {
        return configured() ? callback.resolve(PAGE).toASCIIString() + "#invite=" + invitation : null;
    }

    URI authorize(String state) {
        return UriComponentsBuilder.fromUri(endpoint("authorize"))
            .queryParam("client_id", "{client}").queryParam("display", "page")
            .queryParam("state", "{state}").queryParam("response_type", "code")
            .queryParam("redirect_uri", "{callback}").queryParam("scope", "base.profile")
            .encode().buildAndExpand(clientId, state, callback.toASCIIString()).toUri();
    }

    String verifiedSubject(String code) throws IOException, InterruptedException {
        var request = Json.obj().put("grant_type", "authorization_code").put("code", code)
            .put("client_id", clientId).put("client_secret", clientSecret).put("redirect_uri", callback.toASCIIString());
        var tokenReply = send(HttpRequest.newBuilder(endpoint("accesstoken"))
            .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(Json.write(request))));
        String token = tokenReply.path("accessToken").asText("");
        if (token.isBlank()) token = tokenReply.path("access_token").asText("");
        if (token.isBlank() || token.length() > 8192) throw new IOException("Invalid W3 token response");
        var userInfo = UriComponentsBuilder.fromUri(endpoint("userinfo")).queryParam("access_token", "{token}")
            .queryParam("scope", "base.profile").queryParam("client_id", "{client}")
            .encode().buildAndExpand(token, clientId).toUri();
        String subject = send(HttpRequest.newBuilder(userInfo).GET()).path("uid").textValue();
        if (subject == null || subject.isBlank()) throw new IOException("Missing W3 identity");
        return subject;
    }

    private JsonNode send(HttpRequest.Builder request) throws IOException, InterruptedException {
        var response = http.send(request.timeout(TIMEOUT).header("Accept", "application/json").build(),
            HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200 || response.body().length() > 32768) throw new IOException("W3 request failed");
        try {
            JsonNode body = Json.read(response.body());
            String errorCode = body.path("errorCode").asText("");
            if (!body.isObject() || body.hasNonNull("error") || (!errorCode.isEmpty() && !"0".equals(errorCode)))
                throw new IOException("W3 request was rejected");
            return body;
        } catch (RuntimeException malformed) {
            throw new IOException("Invalid W3 response");
        }
    }

    private URI endpoint(String action) {
        return provider.resolve("/saaslogin1/oauth2/" + action);
    }

    private static URI uri(String text) {
        try {
            URI uri = URI.create(text);
            if (uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) return null;
            if ("https".equalsIgnoreCase(uri.getScheme())) return uri;
            return "http".equalsIgnoreCase(uri.getScheme()) && LOOPBACK.contains(uri.getHost()) ? uri : null;
        } catch (IllegalArgumentException invalid) {
            return null;
        }
    }
}
