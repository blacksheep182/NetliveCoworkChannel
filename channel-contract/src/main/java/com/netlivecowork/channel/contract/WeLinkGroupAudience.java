package com.netlivecowork.channel.contract;

import java.time.Instant;
import java.util.Set;

/** An authoritative roster from the platform for the current adapter account and group. */
public record WeLinkGroupAudience(String groupId, long revision, Set<String> accounts, Instant validUntil) {
    public WeLinkGroupAudience {
        Producer.requireText(groupId, "groupId");
        if (revision < 1 || accounts == null || validUntil == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid WeLink audience snapshot");
        }
        for (String account : accounts) Producer.requireText(account, "audience account");
        accounts = Set.copyOf(accounts);
    }
}
