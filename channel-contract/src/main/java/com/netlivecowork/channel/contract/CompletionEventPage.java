package com.netlivecowork.channel.contract;

import java.util.List;

/** The next durable position of a verified session's successful root task events. */
public record CompletionEventPage(String nextCursor, List<VerifiedBackendEvent> events, boolean gap) {
    public CompletionEventPage {
        events = List.copyOf(events);
    }
}
