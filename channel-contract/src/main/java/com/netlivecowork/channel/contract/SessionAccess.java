package com.netlivecowork.channel.contract;

import java.time.Instant;
import java.util.List;

/** Personal Channel exposure management DTOs; selecting a session never creates resource rights. */
public final class SessionAccess {
    private SessionAccess() {}
    /** Only a trusted backend adapter produces this verified catalog; no physical routing is public. */
    /** Internal authenticated CoWork management context; never deserialized from page JSON or persisted. */
    public record Manager(String principalRef, String authenticationRef, Instant validUntil,
                          String subjectIssuer, String subject, String userJwt) {
        public Manager(String principalRef, String authenticationRef, Instant validUntil, String subjectIssuer, String subject) {
            this(principalRef, authenticationRef, validUntil, subjectIssuer, subject, null);
        }
        public Manager { userJwt = userJwt == null || userJwt.isBlank() ? null : userJwt.trim(); }
        @Override public String toString() { return "Manager[principalRef=" + principalRef + ", hasUserJwt=" + (userJwt != null) + "]"; }
    }
    public record DegradedSource(String location, String serviceRef, String reason) {}
    public record Candidate(TargetSummary summary, TargetOwnership ownership, String workspaceLabel, String status,
                            String workspaceRef, String location) {
        public Candidate(TargetSummary summary, TargetOwnership ownership, String workspaceLabel, String status) {
            this(summary, ownership, workspaceLabel, status, null, "local");
        }
    }
    public record Catalog(String principalRef, String authenticationRef, Instant verifiedAt,
                          List<Candidate> candidates, List<DegradedSource> degradedSources) {
        public Catalog(String principalRef, String authenticationRef, Instant verifiedAt, List<Candidate> candidates) {
            this(principalRef, authenticationRef, verifiedAt, candidates, List.of());
        }
        public Catalog {
            candidates = candidates == null ? List.of() : List.copyOf(candidates);
            degradedSources = degradedSources == null ? List.of() : List.copyOf(degradedSources);
        }
    }
    public record Item(String targetRef, String label, String workspaceLabel, String status, boolean selected,
                       String workspaceRef, String location) {
        public Item(String targetRef, String label, String workspaceLabel, String status, boolean selected) {
            this(targetRef, label, workspaceLabel, status, selected, null, "local");
        }
    }
    public record View(long revision, String principalRef, List<Item> items, List<DegradedSource> degradedSources) {
        public View(long revision, String principalRef, List<Item> items) {
            this(revision, principalRef, items, List.of());
        }
        public View {
            items = items == null ? List.of() : List.copyOf(items);
            degradedSources = degradedSources == null ? List.of() : List.copyOf(degradedSources);
        }
    }
    public record Save(String requestId, long expectedRevision, List<String> targetRefs, List<String> workspaceRefs) {
        public Save(String requestId, long expectedRevision, List<String> targetRefs) {
            this(requestId, expectedRevision, targetRefs, null);
        }
        public Save {
            targetRefs=targetRefs==null?List.of():List.copyOf(targetRefs);
            if(workspaceRefs!=null)workspaceRefs=List.copyOf(workspaceRefs);
        }
    }
    public record Saved(String requestId, long revision, List<String> targetRefs) {
        public Saved { targetRefs=List.copyOf(targetRefs); }
    }
}
