package com.netlivecowork.channel.contract;
/** Backend-confirmed project grouping, never the trusted deployment workspace. */
public record SessionWorkspace(String sessionWorkspaceRef, String label, boolean canCreate, String location) {
    public SessionWorkspace(String ref,String label) { this(ref,label,false,"local"); }
    public SessionWorkspace(String ref,String label,boolean canCreate) { this(ref,label,canCreate,"local"); }
    public SessionWorkspace {
        Producer.requireText(sessionWorkspaceRef, "sessionWorkspaceRef");
        Producer.requireText(label, "workspace label");
        location = (location == null || location.isBlank()) ? "local" : location;
    }
}
