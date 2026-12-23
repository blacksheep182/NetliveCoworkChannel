package com.netlivecowork.channel.contract;

import java.net.URI;
import java.util.Locale;

/** Normalized web reference attached to an assistant message, history item, or task completion. */
public record WebSource(String url, String title, String domain, String kind) {

    public static final int MAX_COUNT = 20;
    public static final int MAX_URL_LENGTH = 2048;
    public static final int MAX_TITLE_LENGTH = 256;
    public static final int MAX_DOMAIN_LENGTH = 255;

    public WebSource {
        Producer.requireText(url, "source.url");
        url = url.trim();
        if (url.length() > MAX_URL_LENGTH || !isHttpUrl(url)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "source.url must be a valid http(s) URL within " + MAX_URL_LENGTH + " chars");
        }
        Producer.requireText(title, "source.title");
        title = title.trim();
        if (title.length() > MAX_TITLE_LENGTH) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "source.title exceeds " + MAX_TITLE_LENGTH + " chars");
        }
        Producer.requireText(domain, "source.domain");
        domain = domain.trim();
        if (domain.length() > MAX_DOMAIN_LENGTH) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "source.domain exceeds " + MAX_DOMAIN_LENGTH + " chars");
        }
        Producer.requireText(kind, "source.kind");
        if (!"search".equals(kind) && !"fetch".equals(kind)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "source.kind must be 'search' or 'fetch'");
        }
    }

    private static boolean isHttpUrl(String raw) {
        String lower = raw.toLowerCase(Locale.ROOT);
        if (!lower.startsWith("http://") && !lower.startsWith("https://")) {
            return false;
        }
        try {
            URI uri = URI.create(raw);
            String scheme = uri.getScheme();
            return ("http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme))
                && uri.getHost() != null && !uri.getHost().isBlank();
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
