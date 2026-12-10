package com.netlivecowork.channel.contract;

/** L2-verified group authority. L3 binds it to the concrete request and the registered Host resource. */
public record WeLinkGroupExecution(String groupRef, String owner, String subject, long revision, String action) {
    public WeLinkGroupExecution {
        Producer.requireText(groupRef, "groupRef");
        Producer.requireText(owner, "owner");
        Producer.requireText(subject, "subject");
        Producer.requireText(action, "action");
        if (revision < 1) throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid group revision");
    }
}
