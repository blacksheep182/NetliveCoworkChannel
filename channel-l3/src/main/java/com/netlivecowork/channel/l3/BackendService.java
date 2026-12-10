package com.netlivecowork.channel.l3;

/**
 * 后端服务登记。{@code baseUrl} 与 {@code credentialRef} 只存在于 L3（INV-11、52）；
 * credentialRef 是不透明引用，凭证原文经受限设施取得，永不进入业务包或日志。
 */
public record BackendService(String serviceRef, String tenantRef, String workspaceRef, String label,
                             String baseUrl, AccessType accessType, String credentialRef, boolean enabled, String deviceRef) {

    public BackendService {
        serviceRef = requireText(serviceRef, "serviceRef");
        tenantRef = requireText(tenantRef, "tenantRef");
        workspaceRef = requireText(workspaceRef, "workspaceRef");
        label = requireText(label, "label");
        accessType = accessType == null ? AccessType.CLOUD : accessType;
        if (accessType == AccessType.CONNECTOR) {
            deviceRef = requireText(deviceRef, "deviceRef");
            baseUrl = null;
        } else {
            baseUrl = requireText(baseUrl, "baseUrl");
            var uri = java.net.URI.create(baseUrl);
            String host = uri.getHost();
            boolean loopback = host != null && java.util.Set.of("127.0.0.1","localhost","[::1]","::1").contains(host);
            boolean allowedHttp = "http".equals(uri.getScheme()) && (loopback
                || (accessType == AccessType.CLOUD && allowPrivateHttpBackends() && isPrivateOrContainerHost(host)));
            if (uri.getUserInfo()!=null || uri.getQuery()!=null || uri.getFragment()!=null || host==null
                || !("https".equals(uri.getScheme()) || allowedHttp)
                || (accessType==AccessType.LOCAL && !loopback))
                throw new IllegalArgumentException("backend entry must be trusted HTTPS or a loopback development endpoint");
        }
        credentialRef = credentialRef == null || credentialRef.isBlank() ? null : credentialRef;
    }

    static boolean allowPrivateHttpBackends() {
        String prop = System.getProperty("channel.allowPrivateHttpBackends");
        String value = prop != null ? prop : System.getenv("CHANNEL_ALLOW_PRIVATE_HTTP_BACKENDS");
        return value != null && ("true".equalsIgnoreCase(value.trim()) || "1".equals(value.trim()));
    }

    static boolean isPrivateOrContainerHost(String host) {
        if (host == null || host.isBlank()) return false;
        String lower = host.toLowerCase(java.util.Locale.ROOT);
        if ("localhost".equals(lower) || "::1".equals(lower) || "[::1]".equals(lower)) return true;
        // Single-label container/service DNS name on local Docker bridge (e.g. "gateway", "agent-1").
        if (lower.indexOf('.') < 0 && lower.indexOf(':') < 0 && lower.matches("[a-z0-9][a-z0-9-]{0,62}")) {
            return true;
        }
        // Parse literal IPv4 octets without performing DNS lookups.
        String[] parts = lower.split("\\.", -1);
        if (parts.length != 4) return false;
        int[] o = new int[4];
        for (int i = 0; i < 4; i++) {
            if (!parts[i].matches("[0-9]{1,3}")) return false;
            int v = Integer.parseInt(parts[i]);
            if (v < 0 || v > 255) return false;
            o[i] = v;
        }
        return o[0] == 127
            || o[0] == 10
            || (o[0] == 172 && o[1] >= 16 && o[1] <= 31)
            || (o[0] == 192 && o[1] == 168);
    }

    public BackendService(String serviceRef, String tenantRef, String workspaceRef, String label,
                          String baseUrl, AccessType accessType, String credentialRef, boolean enabled) {
        this(serviceRef,tenantRef,workspaceRef,label,baseUrl,accessType,credentialRef,enabled,null);
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
}
