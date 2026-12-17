package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.util.List;

/**
 * 用户级语言偏好存储（基于现有 l2_kv_store，kind='USER_LOCALE'）。
 * 未单独设置时回退到服务端默认语言（默认简体中文，可通过 channel.default-locale 覆盖）。
 */
final class UserLocaleService {

    private static final String KIND = "USER_LOCALE";

    private final Db db;
    private final ChannelLocale defaultLocale;

    UserLocaleService(Db db, ChannelLocale defaultLocale) {
        this.db = db;
        this.defaultLocale = defaultLocale == null ? ChannelLocale.ZH : defaultLocale;
    }

    static UserLocaleService fixed(ChannelLocale locale) {
        return new UserLocaleService(null, locale);
    }

    ChannelLocale defaultLocale() {
        return defaultLocale;
    }

    ChannelLocale get(String callerRef) {
        if (db == null || callerRef == null || callerRef.isBlank()) {
            return defaultLocale;
        }
        String raw = db.queryOne(
            "SELECT payload FROM l2_kv_store WHERE kind=? AND k1=? AND k2='' AND k3=''",
            rs -> rs.getString(1), KIND, callerRef);
        return ChannelLocale.parseOrDefault(raw, defaultLocale);
    }

    ChannelLocale set(String callerRef, ChannelLocale locale) {
        ChannelLocale effective = locale == null ? defaultLocale : locale;
        if (db == null || callerRef == null || callerRef.isBlank()) {
            return effective;
        }
        db.tx(c -> {
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES(?, ?, '', '', 1, NULL, ?, NULL)
                ON CONFLICT(kind, k1, k2, k3) DO UPDATE SET payload=excluded.payload
                """, KIND, callerRef, effective.wire());
            return null;
        });
        return effective;
    }

    /**
     * 为 L1 适配器解析语言：
     * 1. 若提供了外部发送人账号，优先按该入口的身份绑定解析发送人语言；
     * 2. 否则按托管入口所有者（l2_entry_permissions.owner_principal_ref）解析；
     * 3. 否则若该入口仅绑定了单一用户身份，则沿用该用户语言；
     * 4. 最终回退到服务端默认语言。
     */
    ChannelLocale resolveForEntry(EntryConfig entry, DirectoryRepository directory, String externalSubjectKey) {
        if (db == null || entry == null) {
            return defaultLocale;
        }
        if (directory != null && externalSubjectKey != null && !externalSubjectKey.isBlank()) {
            var identity = directory.identity(entry.entryRef(), entry.accountBindingEpoch(), "USER", externalSubjectKey);
            if (identity != null && identity.callerRef() != null && !identity.callerRef().isBlank()) {
                return get(identity.callerRef());
            }
        }
        String policy = entry.channelPolicyRef();
        if (policy != null && policy.startsWith("host/")) {
            String[] parts = policy.split("/", -1);
            if (parts.length == 3 && !parts[2].isBlank()) {
                String owner = db.queryOne(
                    "SELECT owner_principal_ref FROM l2_entry_permissions WHERE permission_ref=?",
                    rs -> rs.getString(1), parts[2]);
                if (owner != null && !owner.isBlank()) {
                    return get(owner);
                }
            }
        }
        List<String> boundCallers = db.query(
            "SELECT DISTINCT caller_ref FROM l2_identity_bindings WHERE entry_ref=? AND account_binding_epoch=? LIMIT 2",
            rs -> rs.getString(1), entry.entryRef(), entry.accountBindingEpoch());
        if (boundCallers.size() == 1 && boundCallers.getFirst() != null && !boundCallers.getFirst().isBlank()) {
            return get(boundCallers.getFirst());
        }
        return defaultLocale;
    }
}
