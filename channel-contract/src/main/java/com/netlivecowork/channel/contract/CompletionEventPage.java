package com.netlivecowork.channel.contract;

import java.util.List;

/** Terminal task events and the next durable position in a verified session. */
public record CompletionEventPage(String nextCursor, List<VerifiedBackendEvent> events, boolean gap, boolean hasMore) {
    public CompletionEventPage(String nextCursor, List<VerifiedBackendEvent> events, boolean gap) {
        this(nextCursor, events, gap, false);
    }

    public CompletionEventPage {
        events = List.copyOf(events);
    }
}
