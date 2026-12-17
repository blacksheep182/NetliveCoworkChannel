package com.netlivecowork.channel.contract;

import java.util.Locale;

/**
 * Channel 面向用户的交互语言。默认支持简体中文（zh）与英文（en）。
 */
public enum ChannelLocale {
    ZH("zh"),
    EN("en");

    private final String wire;

    ChannelLocale(String wire) {
        this.wire = wire;
    }

    public String wire() {
        return wire;
    }

    public boolean isEnglish() {
        return this == EN;
    }

    /** 解析用户输入或配置中的语言标识；不可识别时返回 null。 */
    public static ChannelLocale parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT).replace('_', '-');
        if (normalized.equals("zh") || normalized.startsWith("zh-")
                || normalized.equals("cn") || normalized.equals("chinese")
                || normalized.equals("中文") || normalized.equals("简体中文")) {
            return ZH;
        }
        if (normalized.equals("en") || normalized.startsWith("en-")
                || normalized.equals("english") || normalized.equals("英文")
                || normalized.equals("英语")) {
            return EN;
        }
        return null;
    }

    public static ChannelLocale parseOrDefault(String raw, ChannelLocale fallback) {
        ChannelLocale parsed = parse(raw);
        return parsed != null ? parsed : (fallback == null ? ZH : fallback);
    }

    public String displayName(ChannelLocale displayIn) {
        ChannelLocale target = displayIn == null ? ZH : displayIn;
        if (this == ZH) {
            return target == EN ? "Chinese (zh)" : "简体中文";
        }
        return target == EN ? "English" : "English (en)";
    }
}
