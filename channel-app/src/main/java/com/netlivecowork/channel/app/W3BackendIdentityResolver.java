package com.netlivecowork.channel.app;

import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.l3.BackendCallBinding;
import com.netlivecowork.channel.l3.BackendIdentityResolver;
import com.netlivecowork.channel.l3.ProtocolJson;
import com.netlivecowork.channel.l3.ServiceCredentialResolver;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Uses each actual operator's existing W3 proof, with a short-lived HTTP request binding. */
final class W3BackendIdentityResolver implements BackendIdentityResolver {
    private static final Logger log = LoggerFactory.getLogger(W3BackendIdentityResolver.class);
    private final ChannelProperties properties;
    private final ServiceCredentialResolver credentials;
    private final Clock clock;
    private final java.util.concurrent.ConcurrentHashMap<String,String> verifiedDesktopProofs=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String,ChannelProperties.Service> dynamicServices=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String,String> principalToSurrogate=new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.ConcurrentHashMap<String,String> surrogateToPrincipal=new java.util.concurrent.ConcurrentHashMap<>();

    void rememberCloudSubject(String principalRef, String surrogateId) {
        if (!text(principalRef) || !text(surrogateId)) return;
        String p = principalRef.trim();
        String s = surrogateId.trim();
        String existingOwner = surrogateToPrincipal.get(s);
        if (existingOwner != null && !existingOwner.equals(p)) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "Cloud surrogate identity is already bound to another account");
        }
        principalToSurrogate.put(p, s);
        surrogateToPrincipal.put(s, p);
    }

    void registerDynamicService(ChannelProperties.Service service) {
        if (service != null && text(service.serviceRef())) {
            dynamicServices.put(service.serviceRef(), service);
        }
    }

    private ChannelProperties.Service findEnabledService(String serviceRef) {
        var configured = properties.services().stream()
            .filter(item -> item.enabled() && item.serviceRef().equals(serviceRef))
            .findFirst().orElse(null);
        if (configured != null) return configured;
        var dyn = dynamicServices.get(serviceRef);
        return dyn != null && dyn.enabled() ? dyn : null;
    }

    private java.util.stream.Stream<ChannelProperties.Service> allEnabledServices() {
        return java.util.stream.Stream.concat(
            properties.services().stream().filter(ChannelProperties.Service::enabled),
            dynamicServices.values().stream().filter(ChannelProperties.Service::enabled)
        );
    }
    void useVerifiedDesktopProof(String serviceRef,com.netlivecowork.channel.contract.SessionAccess.Manager manager,String opaque) {
        var envelope=Json.read(new String(Base64.getUrlDecoder().decode(opaque),StandardCharsets.UTF_8));
        Json.onlyFields(envelope,"uid","session_proof");
        if(!Objects.equals(Json.text(envelope,"uid"),manager.subject())) throw new SecurityException();
        var service = findEnabledService(serviceRef);
        if (service == null || !"w3-desktop-session".equals(service.adapterId())) return;
        verifiedDesktopProofs.put(serviceRef+"\u0000"+manager.principalRef(),Json.text(envelope,"session_proof"));
    }
    private String proof(String serviceRef,ChannelProperties.Principal principal) {
        String current=verifiedDesktopProofs.get(serviceRef+"\u0000"+principal.principalRef());
        if (current != null) return current;
        if ("desktop-runtime".equals(principal.sessionProofRef())) return null;
        try {
            return credentials.resolve(principal.sessionProofRef());
        } catch (ChannelContractException e) {
            log.warn("session proof for principal {} is unavailable; backend call continues without W3 delegation ({})",
                principal.principalRef(), e.getMessage());
            return null;
        }
    }

    W3BackendIdentityResolver(ChannelProperties properties, ServiceCredentialResolver credentials, Clock clock) {
        this.properties = properties;
        this.credentials = credentials;
        this.clock = clock;
        var services = new HashSet<String>();
        var registrations = new HashSet<Registration>();
        for (var service : properties.services()) {
            if (!services.add(service.serviceRef())) throw new IllegalArgumentException("duplicate backend service");
            var registration = registration(service.serviceRef());
            if (registration != null && !registrations.add(registration))
                throw new IllegalArgumentException("duplicate backend identity registration");
            var principals = new HashSet<String>();
            var subjects = new HashSet<String>();
            for (var principal : service.principals()) {
                if (!text(principal.principalRef()) || !text(principal.subject())
                    || !"w3".equals(principal.subjectIssuer())
                    || !principals.add(principal.principalRef()) || !subjects.add(principal.subject()))
                    throw new IllegalArgumentException("invalid or ambiguous backend principal mapping");
            }
        }
    }

    @Override
    public Registration registration(String serviceRef) {
        var service = findEnabledService(serviceRef);
        if (service == null || !text(service.backendId()) || !text(service.clientId())
            || !text(service.backendTenantId()) || !text(service.backendWorkspaceId())
            || !supportedService(service)) return null;
        return new Registration(service.backendId(), service.clientId(), service.backendTenantId(),
            service.backendWorkspaceId(), service.adapterId());
    }

    @Override
    public String principalRef(String serviceRef, String issuer, String subject) {
        var service = findEnabledService(serviceRef);
        if (service == null) return null;
        String mapped = service.principals().stream()
            .filter(principal -> Objects.equals(principal.subjectIssuer(), issuer)
                && Objects.equals(principal.subject(), subject))
            .map(ChannelProperties.Principal::principalRef).findFirst().orElse(null);
        if (mapped != null) return mapped;
        // Dynamic W3 identity mapping: when no static principals whitelist is configured,
        // or for an auto-enrolled desktop service (which registers only the owner principal),
        // verified W3 subjects map directly to user-<uid> (required for WeLink group members).
        if ((service.principals().isEmpty() || dynamicServices.containsKey(serviceRef))
                && "w3-desktop-session".equals(service.adapterId())
                && "w3".equals(issuer) && text(subject)) {
            return "user-" + subject.trim();
        }
        if ("w3-cloud-lite".equals(service.adapterId()) && "w3".equals(issuer) && text(subject)) {
            String bound = surrogateToPrincipal.get(subject.trim());
            if (bound != null) return bound;
            if (service.principals().isEmpty()) {
                return "user-" + subject.trim();
            }
        }
        return null;
    }

    private ChannelProperties.Principal resolvePrincipal(ChannelProperties.Service service, String principalRef) {
        var configured = service.principals().stream()
            .filter(item -> item.principalRef().equals(principalRef)).findFirst().orElse(null);
        if (configured != null) return configured;
        if ("w3-desktop-session".equals(service.adapterId()) && service.principals().isEmpty() && principalRef != null && principalRef.startsWith("user-")
                && verifiedDesktopProofs.containsKey(service.serviceRef() + "\u0000" + principalRef)) {
            return new ChannelProperties.Principal(principalRef, "w3", principalRef.substring(5), "desktop-runtime");
        }
        if ("w3-cloud-lite".equals(service.adapterId()) && text(principalRef)) {
            String surrogate = principalToSurrogate.get(principalRef);
            if (text(surrogate)) {
                return new ChannelProperties.Principal(principalRef, "w3", surrogate, "cloud-keyring");
            }
        }
        return null;
    }

    private CloudDelegationKeyring cloudKeyring() {
        try { return CloudDelegationKeyring.resolve(credentials); }
        catch (RuntimeException e) { log.warn("cloud delegation keyring unavailable ({})", e.getMessage()); return null; }
    }

    private Delegation signCloudJws(CloudDelegationKeyring keyring, Registration reg, String sub, String sessionId,
                                    long epoch, String action, String method, String path, String bodySha,
                                    Instant now, Instant expires) {
        String scope = ("session.create".equals(action) || "message.submit".equals(action) || "interaction.respond".equals(action))
            ? "channel:write" : "channel:read";
        var payload = Json.obj().put("iss", CloudDelegationKeyring.DELEGATION_ISS)
            .put("scope", scope).put("backend_id", reg.backendId()).put("client_id", reg.clientId())
            .put("tenant_id", reg.tenantId()).put("workspace_id", reg.workspaceId())
            .put("resource_epoch", epoch).put("action", action).put("http_method", method).put("http_path", path)
            .put("body_sha256", bodySha).put("iat", now.getEpochSecond()).put("exp", expires.getEpochSecond());
        if (sub == null) payload.putNull("sub"); else payload.put("sub", sub);
        if (sessionId == null) payload.putNull("session_id"); else payload.put("session_id", sessionId);
        return new Delegation(keyring.signJws(payload, CloudDelegationKeyring.DELEGATION_TYP), "w3", sub == null ? "" : sub, expires);
    }

    @Override
    public Delegation capabilitiesDelegation(String serviceRef, String path) {
        var service = findEnabledService(serviceRef);
        var reg = service != null && "w3-cloud-lite".equals(service.adapterId()) && text(path) ? registration(serviceRef) : null;
        var keyring = reg != null ? cloudKeyring() : null;
        if (keyring == null) return null;
        Instant now = clock.instant();
        return signCloudJws(keyring, reg, null, null, 1L, "capabilities.read", "GET", path,
            ProtocolJson.digest(Json.obj()), now, now.plusSeconds(45));
    }

    @Override
    public Delegation obtain(TrustedCall call, BackendCallBinding binding) {
        if (!properties.tenantRef().equals(call.tenantRef())
            || !properties.workspaceRef().equals(call.workspaceRef())) return null;
        var service = allEnabledServices().filter(item ->
            Objects.equals(item.backendId(), binding.backendId())
            && Objects.equals(item.clientId(), binding.clientId())
            && Objects.equals(item.backendTenantId(), binding.tenantId())
            && Objects.equals(item.backendWorkspaceId(), binding.workspaceId())
            && supportedService(item)
            && resolvePrincipal(item, call.principalRef()) != null).findFirst().orElse(null);
        if (service == null) return null;
        var principal = resolvePrincipal(service, call.principalRef());
        if (principal == null) return null;
        Instant now = clock.instant();
        Instant expires = now.plusSeconds(45);
        if (call.deadline() != null && call.deadline().isBefore(expires)) expires = call.deadline();
        if (!expires.isAfter(now)) return null;
        if ("w3-cloud-lite".equals(service.adapterId())) {
            var keyring = cloudKeyring();
            var reg = keyring != null ? registration(service.serviceRef()) : null;
            return reg == null ? null : signCloudJws(keyring, reg, principal.subject(), binding.sessionId(),
                binding.resourceEpoch(), binding.action(), binding.method(), binding.path(), binding.bodySha256(), now, expires);
        }
        if (!text(principal.sessionProofRef())) return null;
        String proof = proof(service.serviceRef(),principal);
        if (!text(proof)) return null;
        var payload = Json.obj().put("backend_id", binding.backendId()).put("client_id", binding.clientId())
            .put("tenant_id", binding.tenantId()).put("workspace_id", binding.workspaceId())
            .put("resource_epoch", binding.resourceEpoch()).put("session_id", binding.sessionId())
            .put("subject_issuer", principal.subjectIssuer()).put("subject", principal.subject())
            .put("action", binding.action()).put("http_method", binding.method())
            .put("http_path", binding.path()).put("body_sha256", binding.bodySha256())
            .put("expires_at", expires.toString());
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(proof.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            String signature = HexFormat.of().formatHex(mac.doFinal(
                ProtocolJson.canonical(payload).getBytes(StandardCharsets.UTF_8)));
            var envelope = Json.obj().put("uid", principal.subject())
                .put("expires_at", expires.toString()).put("signature", signature);
            String opaque = Base64.getUrlEncoder().withoutPadding().encodeToString(
                ProtocolJson.canonical(envelope).getBytes(StandardCharsets.UTF_8));
            return new Delegation(opaque, principal.subjectIssuer(), principal.subject(), expires);
        } catch (Exception error) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "W3 request binding unavailable");
        }
    }

    @Override
    public Delegation catalogIdentity(TrustedCall call, String serviceRef) {
        if(!properties.tenantRef().equals(call.tenantRef()) || !properties.workspaceRef().equals(call.workspaceRef())) return null;
        var service = findEnabledService(serviceRef);
        if (service == null || registration(serviceRef) == null) return null;
        var principal = resolvePrincipal(service, call.principalRef());
        if (principal == null) return null;
        Instant expiry = clock.instant().plusSeconds(30);
        if (call.deadline() != null && call.deadline().isBefore(expiry)) expiry = call.deadline();
        if ("w3-cloud-lite".equals(service.adapterId())) {
            boolean hasLiveJwt = call.userJwt() != null && !call.userJwt().isBlank();
            if (!hasLiveJwt && cloudKeyring() == null) return null;
            return new Delegation("cloud-lite", principal.subjectIssuer(), principal.subject(), expiry);
        }
        if (!text(principal.sessionProofRef())) return null;
        String proof=proof(serviceRef,principal);
        if (!text(proof)) {
            // Auto-enrolled single-user desktop L3-lite services continue working across Channel restarts
            // without requiring an in-memory W3 desktop proof.
            if ("w3-desktop-session".equals(service.adapterId()) && "desktop-runtime".equals(principal.sessionProofRef())) {
                return new Delegation("desktop-lite", principal.subjectIssuer(), principal.subject(), expiry);
            }
            return null;
        }
        var envelope=Json.obj().put("uid",principal.subject()).put("session_proof",proof);
        String opaque=Base64.getUrlEncoder().withoutPadding().encodeToString(ProtocolJson.canonical(envelope).getBytes(StandardCharsets.UTF_8));
        return new Delegation(opaque,principal.subjectIssuer(),principal.subject(),expiry);
    }

    private static boolean supportedService(ChannelProperties.Service service) {
        return "w3-desktop-session".equals(service.adapterId())
            || ("CLOUD".equalsIgnoreCase(service.accessType())
                && ("w3-cloud-delegation".equals(service.adapterId()) || "w3-cloud-lite".equals(service.adapterId())));
    }

    private static boolean text(String value) { return value != null && !value.isBlank(); }
}
