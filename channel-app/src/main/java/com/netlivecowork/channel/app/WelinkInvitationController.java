package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.SubstrateJwtVerifier;
import com.netlivecowork.channel.infra.Ids;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.Duration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.ResponseCookie;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Browser invitation exchange. A W3 sign-in produces only a short-lived group confirmation code. */
@RestController
final class WelinkInvitationController {
    private final ChannelRuntime runtime;
    private final WelinkBrowserLogin browserLogin;

    WelinkInvitationController(ChannelRuntime runtime, WelinkBrowserLogin browserLogin) {
        this.runtime = runtime;
        this.browserLogin = browserLogin;
    }

    @GetMapping(value = WelinkBrowserLogin.PAGE, produces = MediaType.TEXT_HTML_VALUE)
    ResponseEntity<Resource> invitationPage() {
        return ResponseEntity.ok().headers(browserHeaders()).contentType(new MediaType("text", "html", java.nio.charset.StandardCharsets.UTF_8))
            .body(new ClassPathResource("welink/invite.html"));
    }

    @PostMapping(value = WelinkBrowserLogin.START, consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<ObjectNode> startBrowser(@RequestBody JsonNode body) {
        if (!browserLogin.configured()) return error(503, "浏览器 W3 登录暂不可用，请联系管理员。");
        String state = Ids.random(40);
        String browser = Ids.random(40);
        try {
            Json.onlyFields(body, "invitation");
            runtime.l2().startWelinkBrowserLogin(Json.text(body, "invitation"), state, browser);
            return ResponseEntity.ok().headers(browserHeaders()).header(HttpHeaders.SET_COOKIE, cookie(state, browser, 300))
                .body(Json.obj().put("authorizationUrl", browserLogin.authorize(state).toASCIIString()));
        } catch (ChannelContractException invalid) {
            return error(403, "邀请已失效，请向群持有人索取新链接。");
        }
    }

    @GetMapping(value = WelinkBrowserLogin.CALLBACK, produces = MediaType.TEXT_HTML_VALUE)
    ResponseEntity<String> browserCallback(HttpServletRequest request, @RequestParam(required = false) String state,
                                           @RequestParam(required = false) String code) {
        if (!browserLogin.configured()) return result(503, "浏览器 W3 登录暂不可用，请联系管理员。", null, null);
        if (state == null || !state.matches("[0-9a-z]{40}"))
            return result(403, "登录已失效，请重新打开邀请链接。", null, null);
        String browser = null;
        Cookie[] cookies = request.getCookies();
        if (cookies != null) {
            for (Cookie cookie : cookies) {
                if (cookieName(state).equals(cookie.getName())) browser = cookie.getValue();
            }
        }
        if (browser == null || !browser.matches("[0-9a-z]{40}"))
            return result(403, "请在打开邀请链接的浏览器中完成登录。", null, null);
        String clear = cookie(state, "", 0);
        try {
            String invitation = runtime.l2().consumeWelinkBrowserLogin(state, browser);
            if (code == null || code.isBlank() || code.length() > 2048)
                return result(403, "登录未完成，请重新打开邀请链接。", null, clear);
            String subject = browserLogin.verifiedSubject(code);
            var redeemed = runtime.l2().redeemWelinkBrowserInvitation(invitation, subject);
            return result(200, "请在原 WeLink 群里 @助手 并发送以下命令。确认码在 5 分钟后过期。", redeemed.path("confirmationCode").textValue(), clear);
        } catch (ChannelContractException invalid) {
            return result(403, "此 W3 账号无法使用该邀请，或邀请已失效。请核对账号和邀请链接。", null, clear);
        } catch (IOException unavailable) {
            return result(502, "W3 登录校验失败，请重新打开邀请链接。", null, clear);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return result(503, "W3 登录校验中断，请重新打开邀请链接。", null, clear);
        }
    }

    @PostMapping("/api/v1/welink/group-invitations/redeem")
    ResponseEntity<ObjectNode> redeem(@RequestHeader(value="Authorization", required=false) String authorization,
                                      @RequestBody JsonNode body) {
        if (authorization == null || !authorization.startsWith("Bearer ") || authorization.length() > 8192) {
            return error(401, "A current W3 sign-in is required");
        }
        try {
            Json.onlyFields(body, "invitation");
            var claims = SubstrateJwtVerifier.verify(authorization.substring(7).trim());
            return ResponseEntity.ok().header("Cache-Control", "no-store")
                .body(runtime.l2().redeemWelinkInvitation(Json.text(body, "invitation"), claims.principalSubject()));
        } catch (SecurityException e) {
            return error(401, "A current W3 sign-in is required");
        } catch (ChannelContractException e) {
            return error(403, "The WeLink invitation is invalid or expired");
        }
    }

    private ResponseEntity<ObjectNode> error(int status, String message) {
        return ResponseEntity.status(status).headers(browserHeaders()).body(Json.obj().put("message", message));
    }

    private String cookieName(String state) {
        return (browserLogin.secureCookie() ? "__Secure-" : "") + "welink-w3-" + state.substring(0, 16);
    }

    private String cookie(String state, String value, long seconds) {
        return ResponseCookie.from(cookieName(state), value).path(WelinkBrowserLogin.CALLBACK)
            .httpOnly(true).sameSite("Lax").secure(browserLogin.secureCookie()).maxAge(Duration.ofSeconds(seconds)).build().toString();
    }

    private static HttpHeaders browserHeaders() {
        var headers = new HttpHeaders();
        headers.setCacheControl("no-store");
        headers.set("Referrer-Policy", "no-referrer");
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; "
            + "connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'");
        return headers;
    }

    private static ResponseEntity<String> result(int status, String message, String code, String cookie) {
        var headers = browserHeaders();
        if (cookie != null) headers.add(HttpHeaders.SET_COOKIE, cookie);
        String command = code == null ? "" : "<code id=\"join-command\">/group-join " + org.springframework.web.util.HtmlUtils.htmlEscape(code)
            + "</code><button type=\"button\" id=\"copy-command\">复制确认命令</button><p id=\"status\" role=\"status\"></p>";
        return ResponseEntity.status(status).headers(headers).contentType(new MediaType("text", "html", java.nio.charset.StandardCharsets.UTF_8)).body("""
            <!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
            <meta name="viewport" content="width=device-width, initial-scale=1">
            <title>WeLink 群邀请</title><link rel="stylesheet" href="/welink-invite.css">
            <script src="/welink-invite.js" defer></script></head>
            <body data-welink-callback><main><h1>%s</h1><p>%s</p>%s</main></body></html>
            """.formatted(status == 200 ? "W3 登录已验证" : "无法确认邀请",
                org.springframework.web.util.HtmlUtils.htmlEscape(message), command));
    }
}
