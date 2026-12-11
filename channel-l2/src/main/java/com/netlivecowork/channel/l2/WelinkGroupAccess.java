package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.WeLinkGroupAudience;
import com.netlivecowork.channel.contract.WeLinkGroupExecution;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.infra.Ids;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.time.Clock;
import java.time.Duration;
import java.util.TreeSet;

/** Group configuration is independent of both the provider's roster and an entry's personal grants. */
final class WelinkGroupAccess {
    static final String SCOPE = "welink-group";
    static final String ADAPTER = "bridgeruntime";
    private static final Duration CODE_TTL = Duration.ofMinutes(5);
    private static final Duration INVITE_TTL = Duration.ofHours(24);

    private final Db db;
    private final Clock clock;
    private final DirectoryRepository directory;

    WelinkGroupAccess(Db db, Clock clock, DirectoryRepository directory) {
        this.db = db;
        this.clock = clock;
        this.directory = directory;
    }

    static boolean enabled(EntryConfig entry) {
        return entry.enabled() && ADAPTER.equals(entry.adapterType())
            && entry.settings().path("groupChatEnabled").asBoolean(false);
    }

    ObjectNode challenge(EntryConfig entry, String owner, String account) {
        requireEnabled(entry);
        requireIdentity(entry, account, owner);
        String code = Ids.random(20);
        var expires = clock.instant().plus(CODE_TTL);
        db.tx(c -> {
            db.update("DELETE FROM l2_welink_group_codes WHERE expires_at<=?", clock.millis());
            db.update("""
                INSERT INTO l2_welink_group_codes(code_digest,entry_ref,account_epoch,owner_ref,owner_account,expires_at)
                VALUES(?,?,?,?,?,?)
                """, Digests.sha256(code), entry.entryRef(), entry.accountBindingEpoch(), owner, account, expires.toEpochMilli());
            return null;
        });
        return Json.obj().put("code", code).put("expiresAt", expires.toString());
    }

    void connect(EntryConfig entry, String groupId, String account, String code) {
        requireEnabled(entry);
        if (groupId == null || groupId.isBlank() || account == null || account.isBlank()
            || code == null || !code.matches("[0-9a-z]{20}")) {
            throw denied("The WeLink group connection code is invalid");
        }
        db.tx(c -> {
            String digest = Digests.sha256(code);
            long now = clock.millis();
            String owner = db.queryOne("""
                SELECT owner_ref FROM l2_welink_group_codes WHERE code_digest=? AND entry_ref=?
                  AND account_epoch=? AND owner_account=? AND expires_at>?
                """, rs -> rs.getString(1), digest, entry.entryRef(), entry.accountBindingEpoch(), account, now);
            if (owner == null) throw denied("The WeLink group connection code is invalid or expired");
            requireIdentity(entry, account, owner);
            if (db.update("DELETE FROM l2_welink_group_codes WHERE code_digest=? AND expires_at>?", digest, now) != 1) {
                throw denied("The WeLink group connection code is invalid or expired");
            }
            String ref = groupRef(entry, groupId);
            db.update("""
                INSERT INTO l2_welink_groups(group_ref,tenant_ref,workspace_ref,entry_ref,account_epoch,platform_group_id,
                  owner_ref,owner_account,revision) VALUES(?,?,?,?,?,?,?,?,1) ON CONFLICT(group_ref) DO NOTHING
                """, ref, entry.tenantRef(), entry.workspaceRef(), entry.entryRef(), entry.accountBindingEpoch(), groupId,
                owner, account);
            if (!account.equals(requireOwner(entry, ref, owner))) {
                throw denied("The WeLink group is bound to a different owner account");
            }
            return null;
        });
    }

    void observeAudience(EntryConfig entry, WeLinkGroupAudience observed) {
        requireEnabled(entry);
        String ref = groupRef(entry, observed.groupId());
        if (db.queryOne("SELECT group_ref FROM l2_welink_groups WHERE group_ref=?", rs -> rs.getString(1), ref) == null) {
            throw denied("The WeLink group is not connected");
        }
        // Canonical ordering lets equal-version renewals extend freshness only for the same roster.
        String accounts = Json.write(Json.mapper().valueToTree(new TreeSet<>(observed.accounts())));
        db.tx(c -> {
            db.update("""
                INSERT INTO l2_welink_group_audiences(group_ref, revision, accounts, valid_until) VALUES(?,?,?,?)
                ON CONFLICT(group_ref) DO UPDATE SET revision=excluded.revision, accounts=excluded.accounts,
                  valid_until=excluded.valid_until,conflicted=0 WHERE excluded.revision>l2_welink_group_audiences.revision
                  OR (excluded.revision=l2_welink_group_audiences.revision AND excluded.accounts=l2_welink_group_audiences.accounts
                      AND l2_welink_group_audiences.conflicted=0 AND excluded.valid_until>l2_welink_group_audiences.valid_until)
                """, ref, observed.revision(), accounts, observed.validUntil().toEpochMilli());
            db.update("""
                UPDATE l2_welink_group_audiences SET conflicted=1 WHERE group_ref=? AND revision=? AND accounts<>?
                """, ref, observed.revision(), accounts);
            return null;
        });
    }

    enum MemberPolicy {
        OWNER_ONLY, OPEN, WHITELIST;

        static MemberPolicy parse(String raw, MemberPolicy fallback) {
            if (raw == null || raw.isBlank()) return fallback;
            return switch (raw.trim().toUpperCase(java.util.Locale.ROOT)) {
                case "OWNER_ONLY" -> OWNER_ONLY;
                case "OPEN", "ALL_MEMBERS" -> OPEN;
                case "WHITELIST" -> WHITELIST;
                default -> throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    "Unsupported WeLink group memberPolicy: " + raw);
            };
        }
    }

    ObjectNode registerGroup(EntryConfig entry, String owner, String account, String groupId, String displayName) {
        requireEnabled(entry);
        requireIdentity(entry, account, owner);
        if (!validAccount(groupId)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid WeLink groupId");
        }
        String cleanName = sanitizeDisplayName(displayName);
        String ref = groupRef(entry, groupId.trim());
        db.tx(c -> {
            db.update("""
                INSERT INTO l2_welink_groups(group_ref,tenant_ref,workspace_ref,entry_ref,account_epoch,platform_group_id,
                  owner_ref,owner_account,revision,member_policy,display_name)
                VALUES(?,?,?,?,?,?,?,?,1,'OPEN',?) ON CONFLICT(group_ref) DO NOTHING
                """, ref, entry.tenantRef(), entry.workspaceRef(), entry.entryRef(), entry.accountBindingEpoch(),
                groupId.trim(), owner, account, cleanName);
            if (!account.equals(requireOwner(entry, ref, owner))) {
                throw denied("The WeLink group is bound to a different owner account");
            }
            if (cleanName != null) {
                db.update("UPDATE l2_welink_groups SET display_name=? WHERE group_ref=?", cleanName, ref);
            }
            return null;
        });
        return list(entry, owner);
    }

    void removeGroup(EntryConfig entry, String ref, String owner, long revision) {
        String platformGroup = db.queryOne("""
            SELECT platform_group_id FROM l2_welink_groups
            WHERE group_ref=? AND entry_ref=? AND account_epoch=? AND owner_ref=?
            """, rs -> rs.getString(1), ref, entry.entryRef(), entry.accountBindingEpoch(), owner);
        if (platformGroup == null) throw denied("The WeLink group is unavailable to this holder");
        db.tx(c -> {
            int deleted = db.update("DELETE FROM l2_welink_groups WHERE group_ref=? AND revision=?", ref, revision);
            if (deleted != 1) {
                throw new ChannelContractException(ChannelErrorCode.GRANT_REVISION_CONFLICT, "The WeLink group configuration changed");
            }
            db.update("DELETE FROM l2_welink_group_audiences WHERE group_ref=?", ref);
            db.update("DELETE FROM l2_welink_group_invites WHERE group_ref=?", ref);
            db.update("DELETE FROM l2_welink_group_members WHERE group_ref=?", ref);
            db.update("DELETE FROM l2_welink_group_session_changes WHERE group_ref=?", ref);
            return null;
        });
    }

    String activeGroupIdForPush(EntryConfig entry, String ref, String owner) {
        requireEnabled(entry);
        requireOwner(entry, ref, owner);
        String platformGroup = db.queryOne("""
            SELECT platform_group_id FROM l2_welink_groups WHERE group_ref=? AND entry_ref=? AND account_epoch=? AND owner_ref=?
            """, rs -> rs.getString(1), ref, entry.entryRef(), entry.accountBindingEpoch(), owner);
        if (platformGroup == null || !canDisclose(entry, platformGroup)) {
            throw denied("WeLink group disclosure is not active");
        }
        return platformGroup;
    }

    boolean isOpenGroup(EntryConfig entry, String groupId) {
        var access = disclosure(entry, groupId);
        return access != null && access.memberPolicy() == MemberPolicy.OPEN;
    }

    ObjectNode list(EntryConfig entry, String owner) {
        ObjectNode result = Json.obj().put("entryRef", entry.entryRef())
            .put("groupChatEnabled", enabled(entry));
        var items = result.putArray("groups");
        db.query("""
            SELECT g.group_ref,g.platform_group_id,g.session_workspace_ref,g.revision,g.disclosed_audience_revision,
              g.member_policy,g.display_name,a.revision AS audience_revision,a.accounts,a.valid_until,a.conflicted
            FROM l2_welink_groups g LEFT JOIN l2_welink_group_audiences a ON a.group_ref=g.group_ref
            WHERE g.entry_ref=? AND g.account_epoch=? AND g.owner_ref=? ORDER BY g.platform_group_id
            """, rs -> {
                var item = Json.obj().put("groupRef", rs.getString("group_ref"))
                    .put("groupId", rs.getString("platform_group_id")).put("revision", rs.getLong("revision"))
                    .put("workspaceRef", rs.getString("session_workspace_ref"))
                    .put("memberPolicy", MemberPolicy.parse(rs.getString("member_policy"), MemberPolicy.WHITELIST).name());
                String displayName = rs.getString("display_name");
                if (displayName != null && !displayName.isBlank()) {
                    item.put("displayName", displayName);
                }
                var binding = directory.binding(entry.tenantRef(), entry.workspaceRef(),
                    AdmissionService.externalScopeRef(entry, SCOPE, rs.getString("platform_group_id"), ""));
                item.put("selectionRevision", binding == null ? 0 : binding.revision());
                if (binding != null) item.put("currentTargetRef", binding.targetRef());
                var members = item.putArray("members");
                db.query("""
                    SELECT account,revision,can_submit,can_approve,w3_subject FROM l2_welink_group_members WHERE group_ref=? ORDER BY account
                    """, member -> {
                        var node = Json.obj().put("account", member.getString(1)).put("revision", member.getLong(2))
                            .put("canSubmit", member.getBoolean(3)).put("canApprove", member.getBoolean(4));
                        String w3 = member.getString(5);
                        if (w3 != null && !w3.isBlank()) node.put("w3Subject", w3);
                        return node;
                    }, rs.getString("group_ref")).forEach(members::add);
                long observed = rs.getLong("audience_revision");
                boolean current = observed > 0 && !rs.getBoolean("conflicted") && rs.getLong("valid_until") > clock.millis();
                Object disclosedObj = rs.getObject("disclosed_audience_revision");
                long disclosedRev = disclosedObj == null ? -1L : rs.getLong("disclosed_audience_revision");
                boolean ownerConfirmed = disclosedObj != null && disclosedRev == 0L
                    && rs.getString("session_workspace_ref") != null;
                item.put("audienceVerified", current);
                item.put("ownerConfirmed", ownerConfirmed);
                item.put("disclosureActive", enabled(entry) && (ownerConfirmed || (current && observed == disclosedRev)));
                if (current) {
                    item.put("audienceRevision", observed);
                    item.set("accounts", Json.read(rs.getString("accounts")));
                }
                return item;
            }, entry.entryRef(), entry.accountBindingEpoch(), owner).forEach(items::add);
        return result;
    }

    void confirmDisclosure(EntryConfig entry, String ref, String owner, String workspace, long revision, long audienceRevision) {
        confirmDisclosure(entry, ref, owner, workspace, revision, audienceRevision, null, null);
    }

    void confirmDisclosure(EntryConfig entry, String ref, String owner, String workspace, long revision,
                           Long audienceRevision, String memberPolicy, String displayName) {
        requireEnabled(entry);
        long targetAudienceRev = audienceRevision == null ? 0L : audienceRevision;
        if (targetAudienceRev < 0) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid audienceRevision");
        }
        String cleanName = sanitizeDisplayName(displayName);
        db.tx(c -> {
            String ownerAccount = requireOwner(entry, ref, owner);
            requireIdentity(entry, ownerAccount, owner);
            String existingPolicyRaw = db.queryOne("SELECT member_policy FROM l2_welink_groups WHERE group_ref=?",
                rs -> rs.getString(1), ref);
            MemberPolicy defaultPolicy = targetAudienceRev == 0L
                ? MemberPolicy.parse(existingPolicyRaw, MemberPolicy.OPEN)
                : MemberPolicy.parse(existingPolicyRaw, MemberPolicy.WHITELIST);
            MemberPolicy resolvedPolicy = MemberPolicy.parse(memberPolicy, defaultPolicy);
            if (targetAudienceRev > 0L) {
                Audience audience = currentAudience(ref);
                if (audience == null || audience.revision() != targetAudienceRev || !audience.contains(ownerAccount)) {
                    throw denied("The WeLink group audience is unavailable or changed");
                }
            }
            int updated;
            if (cleanName != null) {
                updated = db.update("""
                    UPDATE l2_welink_groups SET session_workspace_ref=?,disclosed_audience_revision=?,
                      member_policy=?,display_name=?,revision=revision+1
                    WHERE group_ref=? AND revision=?
                    """, workspace, targetAudienceRev, resolvedPolicy.name(), cleanName, ref, revision);
            } else {
                updated = db.update("""
                    UPDATE l2_welink_groups SET session_workspace_ref=?,disclosed_audience_revision=?,
                      member_policy=?,revision=revision+1
                    WHERE group_ref=? AND revision=?
                    """, workspace, targetAudienceRev, resolvedPolicy.name(), ref, revision);
            }
            if (updated != 1) {
                throw new ChannelContractException(ChannelErrorCode.GRANT_REVISION_CONFLICT, "The WeLink group configuration changed");
            }
            return null;
        });
    }

    void revokeDisclosure(EntryConfig entry, String ref, String owner, long revision) {
        requireOwner(entry, ref, owner);
        if (db.update("""
            UPDATE l2_welink_groups SET disclosed_audience_revision=NULL,revision=revision+1 WHERE group_ref=? AND revision=?
            """, ref, revision) != 1) {
            throw new ChannelContractException(ChannelErrorCode.GRANT_REVISION_CONFLICT, "The WeLink group configuration changed");
        }
    }

    record SessionChange(String workspace, String platformGroup, String ownerSubject, long groupRevision,
                         long expectedSelection, String result) {}

    SessionChange beginSessionChange(EntryConfig entry, String ref, String owner, String request, long expected) {
        requireEnabled(entry);
        return db.tx(c -> {
            String ownerSubject = requireOwner(entry, ref, owner);
            requireIdentity(entry, ownerSubject, owner);
            var record = db.queryOne("""
                SELECT platform_group_id,session_workspace_ref,revision FROM l2_welink_groups WHERE group_ref=?
                """, rs -> new SessionChange(rs.getString(2), rs.getString(1), ownerSubject, rs.getLong(3), expected, null), ref);
            var original = db.queryOne("""
                SELECT workspace_ref,group_revision,selection_revision,target_ref FROM l2_welink_group_session_changes
                WHERE group_ref=? AND request_id=?
                """, rs -> new SessionChange(rs.getString(1), record.platformGroup(), ownerSubject, rs.getLong(2),
                    rs.getLong(3), rs.getString(4)), ref, request);
            if (original != null) {
                if (original.expectedSelection() != expected) throw sessionChangeConflict();
                return original;
            }
            if (record.workspace() == null) throw denied("A dedicated group workspace is required");
            var scope = AdmissionService.externalScopeRef(entry, SCOPE, record.platformGroup(), "");
            var current = directory.binding(entry.tenantRef(), entry.workspaceRef(), scope);
            if ((current == null ? 0 : current.revision()) != expected) throw sessionChangeConflict();
            if (db.update("""
                INSERT INTO l2_welink_group_session_changes(group_ref,selection_revision,request_id,group_revision,workspace_ref)
                VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING
                """, ref, expected, request, record.groupRevision(), record.workspace()) != 1) throw sessionChangeConflict();
            return record;
        });
    }

    ObjectNode finishSessionChange(EntryConfig entry, String ref, String owner, String request, SessionChange plan,
                                   com.netlivecowork.channel.contract.SessionCreation.Created created) {
        return db.tx(c -> {
            String recorded = db.queryOne("""
                SELECT target_ref FROM l2_welink_group_session_changes WHERE group_ref=? AND request_id=?
                """, rs -> rs.getString(1), ref, request);
            if (recorded != null) return sessionResult(recorded, plan.expectedSelection());
            var item = created.session();
            var facts = created.ownership();
            if (item.workspace() == null || !plan.workspace().equals(item.workspace().sessionWorkspaceRef())
                || !owner.equals(facts.ownerPrincipalRef()) || !item.targetRef().equals(facts.targetRef()))
                throw denied("Desktop Host did not confirm the dedicated session");
            String target = item.targetRef();
            db.update("INSERT INTO l2_welink_group_sessions(target_ref,group_ref) VALUES(?,?) ON CONFLICT DO NOTHING", target, ref);
            String owningGroup = db.queryOne("SELECT group_ref FROM l2_welink_group_sessions WHERE target_ref=?", rs -> rs.getString(1), target);
            if (!ref.equals(owningGroup)) throw denied("Target belongs to a different group");
            directory.upsertTarget(new DirectoryRepository.TargetRow(target, entry.tenantRef(), entry.workspaceRef(),
                item.agentRef(), item.label(), java.util.List.of("text"), com.netlivecowork.channel.contract.TargetSummary.Availability.ONLINE, null, 1));
            directory.applyOwnership(target, entry.tenantRef(), entry.workspaceRef(), owner, facts.resourceEpoch(), facts.revision(), facts.validUntil());
            String scope = AdmissionService.externalScopeRef(entry, SCOPE, plan.platformGroup(), "");
            directory.ensureScope(new DirectoryRepository.ScopeRow(entry.tenantRef(), entry.workspaceRef(), scope,
                entry.entryRef(), entry.accountBindingEpoch(), null, null, null, SCOPE, plan.platformGroup(), "SHARED", true));
            if (!directory.compareAndSetSelection(entry.tenantRef(), entry.workspaceRef(), scope, plan.workspace(),
                target, plan.expectedSelection(), owner)) throw sessionChangeConflict();
            db.update("UPDATE l2_welink_group_session_changes SET target_ref=? WHERE group_ref=? AND request_id=?", target, ref, request);
            return sessionResult(target, plan.expectedSelection());
        });
    }

    void releaseUnstartedSessionChange(String ref, String request) {
        db.update("DELETE FROM l2_welink_group_session_changes WHERE group_ref=? AND request_id=? AND target_ref IS NULL", ref, request);
    }

    static ObjectNode sessionResult(String target, long expectedSelection) {
        return Json.obj().put("currentTargetRef", target).put("selectionRevision", expectedSelection + 1);
    }

    private static ChannelContractException sessionChangeConflict() {
        return new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT, "Current group session changed or another request is pending");
    }

    enum Action { SUBMIT, ANSWER, APPROVE }

    ObjectNode invite(EntryConfig entry, String ref, String owner, String account, String subject,
                      String principal, boolean submit, boolean approve) {
        requireEnabled(entry);
        String ownerAccount = requireOwner(entry, ref, owner);
        if (!validAccount(account) || !validAccount(subject) || principal == null || owner.equals(principal)
            || account.equals(ownerAccount) || (!submit && !approve)) throw denied("Invalid WeLink member invitation");
        String token = Ids.random(32);
        long expires = clock.millis() + INVITE_TTL.toMillis();
        db.tx(c -> {
            Long revision = db.queryOne("SELECT revision FROM l2_welink_groups WHERE group_ref=?", rs -> rs.getLong(1), ref);
            db.update("DELETE FROM l2_welink_group_invites WHERE group_ref=? AND account=?", ref, account);
            db.update("""
                INSERT INTO l2_welink_group_invites(digest,group_ref,group_revision,account,w3_subject,principal_ref,
                  can_submit,can_approve,expires_at) VALUES(?,?,?,?,?,?,?,?,?)
                """, Digests.sha256(token), ref, revision, account, subject, principal, submit ? 1 : 0, approve ? 1 : 0, expires);
            return null;
        });
        return Json.obj().put("invitation", token).put("expiresAt", java.time.Instant.ofEpochMilli(expires).toString());
    }

    ObjectNode redeem(String token, String verifiedSubject) {
        return redeemDigest(invitationDigest(token), verifiedSubject);
    }

    private static String invitationDigest(String token) {
        if (token == null || !token.matches("[0-9a-z]{32}")) {
            throw denied("Invalid or expired WeLink invitation");
        }
        return Digests.sha256(token);
    }

    void startBrowserLogin(String token, String state, String browser) {
        String digest = invitationDigest(token);
        long now = clock.millis();
        db.tx(c -> {
            db.update("DELETE FROM l2_welink_invite_logins WHERE expires_at<=?", now);
            int inserted = db.update("""
                INSERT INTO l2_welink_invite_logins(state_digest,browser_digest,invite_digest,expires_at)
                SELECT ?,?,i.digest,? FROM l2_welink_group_invites i
                JOIN l2_welink_groups g ON g.group_ref=i.group_ref AND g.revision=i.group_revision
                JOIN l2_entries e ON e.entry_ref=g.entry_ref AND e.account_binding_epoch=g.account_epoch AND e.enabled=1
                WHERE i.digest=? AND i.expires_at>? AND i.confirmation_digest IS NULL
                """, Digests.sha256(state), Digests.sha256(browser), now + CODE_TTL.toMillis(), digest, now);
            if (inserted != 1) throw denied("Invalid or expired WeLink invitation");
            return null;
        });
    }

    String consumeBrowserLogin(String state, String browser) {
        String key = Digests.sha256(state);
        String browserKey = Digests.sha256(browser);
        long now = clock.millis();
        return db.tx(c -> {
            String digest = db.queryOne("""
                SELECT invite_digest FROM l2_welink_invite_logins
                WHERE state_digest=? AND browser_digest=? AND expires_at>?
                """, rs -> rs.getString(1), key, browserKey, now);
            if (digest == null || db.update("""
                DELETE FROM l2_welink_invite_logins WHERE state_digest=? AND browser_digest=? AND expires_at>?
                """, key, browserKey, now) != 1) {
                throw denied("Invalid or expired WeLink browser login");
            }
            return digest;
        });
    }

    ObjectNode redeemDigest(String digest, String verifiedSubject) {
        if (!validAccount(verifiedSubject)) {
            throw denied("Invalid or expired WeLink invitation");
        }
        String code = Ids.random(20);
        long now = clock.millis();
        return db.tx(c -> {
            if (db.update("""
                UPDATE l2_welink_group_invites SET confirmation_digest=?,expires_at=?
                WHERE digest=? AND w3_subject=? AND expires_at>? AND confirmation_digest IS NULL
                  AND EXISTS(SELECT 1 FROM l2_welink_groups g JOIN l2_entries e ON e.entry_ref=g.entry_ref
                    AND e.account_binding_epoch=g.account_epoch AND e.enabled=1
                    WHERE g.group_ref=l2_welink_group_invites.group_ref AND g.revision=l2_welink_group_invites.group_revision)
                """, Digests.sha256(code), now + CODE_TTL.toMillis(), digest, verifiedSubject, now) != 1) {
                throw denied("Invalid or expired WeLink invitation");
            }
            return Json.obj().put("confirmationCode", code)
                .put("expiresAt", java.time.Instant.ofEpochMilli(now + CODE_TTL.toMillis()).toString());
        });
    }

    void confirmMember(EntryConfig entry, String groupId, String account, String code) {
        requireEnabled(entry);
        if (code == null || !code.matches("[0-9a-z]{20}") || !validAccount(account)) {
            throw denied("Invalid or expired WeLink member confirmation");
        }
        String ref = groupRef(entry, groupId);
        String digest = Digests.sha256(code);
        db.tx(c -> {
            var member = db.queryOne("""
                SELECT i.principal_ref,i.can_submit,i.can_approve,i.w3_subject FROM l2_welink_group_invites i
                JOIN l2_welink_groups g ON g.group_ref=i.group_ref AND g.revision=i.group_revision
                WHERE i.group_ref=? AND i.account=? AND i.confirmation_digest=? AND i.expires_at>?
                """, rs -> new Member(rs.getString(1), rs.getInt(2), rs.getInt(3), rs.getString(4)), ref, account, digest, clock.millis());
            if (member == null || db.update("DELETE FROM l2_welink_group_invites WHERE confirmation_digest=?", digest) != 1) {
                throw denied("Invalid or expired WeLink member confirmation");
            }
            directory.bindIdentityIfUnclaimed(entry.entryRef(), entry.accountBindingEpoch(), "USER", account, member.principal());
            db.update("""
                INSERT INTO l2_welink_group_members(group_ref,account,principal_ref,revision,can_submit,can_approve,w3_subject)
                VALUES(?,?,?,1,?,?,?) ON CONFLICT(group_ref,account) DO UPDATE SET principal_ref=excluded.principal_ref,
                  revision=l2_welink_group_members.revision+1,can_submit=excluded.can_submit,can_approve=excluded.can_approve,
                  w3_subject=excluded.w3_subject
                """, ref, account, member.principal(), member.submit(), member.approve(), member.subject());
            return null;
        });
    }

    ObjectNode addMember(EntryConfig entry, String ref, String owner, String account, String subject,
                         String principal, boolean submit, boolean approve) {
        requireEnabled(entry);
        String ownerAccount = requireOwner(entry, ref, owner);
        String resolvedSubject = (subject == null || subject.isBlank()) ? account : subject;
        if (!validAccount(account) || !validAccount(resolvedSubject) || principal == null || owner.equals(principal)
            || account.equals(ownerAccount) || (!submit && !approve)) {
            throw denied("Invalid WeLink group member");
        }
        db.tx(c -> {
            directory.bindIdentityIfUnclaimed(entry.entryRef(), entry.accountBindingEpoch(), "USER", account, principal);
            db.update("""
                INSERT INTO l2_welink_group_members(group_ref,account,principal_ref,revision,can_submit,can_approve,w3_subject)
                VALUES(?,?,?,1,?,?,?) ON CONFLICT(group_ref,account) DO UPDATE SET principal_ref=excluded.principal_ref,
                  revision=l2_welink_group_members.revision+1,can_submit=excluded.can_submit,can_approve=excluded.can_approve,
                  w3_subject=excluded.w3_subject
                """, ref, account, principal, submit ? 1 : 0, approve ? 1 : 0, resolvedSubject);
            return null;
        });
        return list(entry, owner);
    }

    void revokeMember(EntryConfig entry, String ref, String owner, String account) {
        requireOwner(entry, ref, owner);
        db.tx(c -> {
            db.update("DELETE FROM l2_welink_group_invites WHERE group_ref=? AND account=?", ref, account);
            db.update("""
                UPDATE l2_welink_group_members SET revision=revision+1,can_submit=0,can_approve=0 WHERE group_ref=? AND account=?
                """, ref, account);
            return null;
        });
    }

    private record Member(String principal, int submit, int approve, String subject) {}

    private static boolean validAccount(String value) {
        return value != null && !value.isBlank() && value.length() <= 128 && !"host-welink".equals(value)
            && value.chars().noneMatch(ch -> Character.isWhitespace(ch) || Character.isISOControl(ch));
    }

    void requireActor(EntryConfig entry, String groupId, String account, String principal, Action action) {
        var access = disclosure(entry, groupId);
        actor(access, account, principal, action);
    }

    private record Actor(String subject, long revision, boolean allowed) {}

    private static String sanitizeDisplayName(String value) {
        if (value == null) return null;
        String trimmed = value.trim();
        if (trimmed.isEmpty()) return null;
        return trimmed.length() > 120 ? trimmed.substring(0, 120) : trimmed;
    }

    private Actor actor(Disclosure access, String account, String principal, Action action) {
        if (access == null) throw denied("The WeLink group access is unavailable");
        if (access.audience() != null && !access.audience().contains(account)) {
            throw denied("The WeLink group access is unavailable");
        }
        if (access.owner().equals(principal) && access.ownerAccount().equals(account)) return new Actor(account, 0, true);
        if (access.memberPolicy() == MemberPolicy.OWNER_ONLY) {
            throw denied("This WeLink group only accepts messages from the group owner");
        }
        var role = db.queryOne("""
            SELECT can_submit,can_approve,revision,w3_subject FROM l2_welink_group_members WHERE group_ref=? AND account=? AND principal_ref=?
            """, rs -> new Actor(rs.getString(4), rs.getLong(3), rs.getBoolean(action == Action.APPROVE ? 2 : 1)),
            access.ref(), account, principal);
        if (role != null && role.allowed() && validAccount(role.subject())) {
            return role;
        }
        if (access.memberPolicy() == MemberPolicy.OPEN && action != Action.APPROVE && validAccount(account)) {
            // Pragmatic 1111/ open-group mode: any verified WeLink sender in a bound group may submit/answer;
            // tool approval remains restricted to the owner or explicitly authorized approvers.
            return new Actor(account, 0, true);
        }
        throw denied("The WeLink member is not authorized for this action");
    }

    private static String wireAction(Action action) {
        return switch (action) {
            case SUBMIT -> "message.submit";
            case ANSWER -> "interaction.answer";
            case APPROVE -> "interaction.approve";
        };
    }

    void capture(EntryConfig entry, DirectoryRepository.ScopeRow scope, DirectoryRepository.AdmissionRow admission,
                 String operation, String target, Action action, Duration lifetime) {
        var access = disclosure(entry, scope.externalKey());
        var actor = actor(access, admission.identitySubjectKey(), admission.callerRef(), action);
        requireGroupSession(entry, scope, target);
        Long position = null;
        if (action == Action.SUBMIT) {
            // Serialize placement for the same CoWork session across Channel processes.
            db.update("""
                INSERT INTO l2_welink_group_queues(target_ref,next_position) VALUES(?,1)
                ON CONFLICT(target_ref) DO UPDATE SET next_position=l2_welink_group_queues.next_position+1
                """, target);
            Long waiting = db.queryOne("""
                SELECT COUNT(*) FROM l2_welink_group_operations g JOIN l2_inbox_operations i ON i.operation_ref=g.operation_ref
                WHERE g.target_ref=? AND g.queue_position IS NOT NULL
                  AND i.status IN ('PENDING_DISPATCH','DISPATCHING') AND g.wait_until>?
                """, rs -> rs.getLong(1), target, clock.millis());
            if (waiting != null && waiting >= 3) {
                throw new ChannelContractException(ChannelErrorCode.RATE_LIMITED, "This WeLink group session already has three waiting messages");
            }
            position = db.queryOne("SELECT next_position FROM l2_welink_group_queues WHERE target_ref=?", rs -> rs.getLong(1), target);
        }
        db.update("""
            INSERT INTO l2_welink_group_operations(operation_ref,group_ref,group_revision,target_ref,owner_subject,
              actor_subject,account,principal_ref,member_revision,action,queue_position,wait_until,dispatch_started)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,0)
            """, operation, access.ref(), access.revision(), target, access.ownerAccount(), actor.subject(),
            admission.identitySubjectKey(), admission.callerRef(), actor.revision(), action.name(), position,
            clock.millis() + lifetime.toMillis());
    }

    record GroupOperation(String target, String account, String principal, long memberRevision, Action action,
                          WeLinkGroupExecution execution, Long position, long waitUntil) {}

    GroupOperation operation(String operationRef) {
        return db.queryOne("SELECT * FROM l2_welink_group_operations WHERE operation_ref=?", rs -> {
            var action = Action.valueOf(rs.getString("action"));
            var execution = new WeLinkGroupExecution(rs.getString("group_ref"), rs.getString("owner_subject"),
                rs.getString("actor_subject"), rs.getLong("group_revision"), wireAction(action));
            long position = rs.getLong("queue_position");
            return new GroupOperation(rs.getString("target_ref"), rs.getString("account"), rs.getString("principal_ref"),
                rs.getLong("member_revision"), action, execution, rs.getObject("queue_position") == null ? null : position,
                rs.getLong("wait_until"));
        }, operationRef);
    }

    boolean current(GroupOperation operation) {
        var execution = operation.execution();
        var access = db.queryOne("""
            SELECT g.owner_ref,g.owner_account,g.revision,g.disclosed_audience_revision,g.member_policy,
              a.revision,a.accounts,a.conflicted,a.valid_until
            FROM l2_welink_groups g
            LEFT JOIN l2_welink_group_audiences a ON a.group_ref=g.group_ref AND a.revision=g.disclosed_audience_revision
            JOIN l2_entries e ON e.entry_ref=g.entry_ref AND e.account_binding_epoch=g.account_epoch AND e.enabled=1
            JOIN l2_welink_group_sessions s ON s.group_ref=g.group_ref AND s.target_ref=?
            WHERE g.group_ref=? AND g.revision=? AND g.session_workspace_ref IS NOT NULL AND g.disclosed_audience_revision IS NOT NULL
            """, rs -> toDisclosure(execution.groupRef(), rs), operation.target(), execution.groupRef(), execution.revision());
        try {
            var actor = actor(access, operation.account(), operation.principal(), operation.action());
            return actor.revision() == operation.memberRevision() && execution.subject().equals(actor.subject());
        } catch (ChannelContractException denied) {
            return false;
        }
    }

    boolean canDisclose(EntryConfig entry, String groupId) {
        return disclosure(entry, groupId) != null;
    }

    boolean isGroupSession(String target) {
        return db.queryOne("SELECT target_ref FROM l2_welink_group_sessions WHERE target_ref=?", rs -> rs.getString(1), target) != null;
    }

    void requireGroupSession(EntryConfig entry, DirectoryRepository.ScopeRow scope, String target) {
        if (scope == null || !scope.shared() || !ADAPTER.equals(entry.adapterType())) return;
        String ref = groupRef(entry, scope.externalKey());
        if (db.queryOne("SELECT target_ref FROM l2_welink_group_sessions WHERE target_ref=? AND group_ref=?",
                rs -> rs.getString(1), target, ref) == null) {
            throw denied("The session is not part of this WeLink group");
        }
    }

    private Disclosure disclosure(EntryConfig entry, String groupId) {
        if (!enabled(entry) || groupId == null || groupId.isBlank()) return null;
        String ref = groupRef(entry, groupId);
        return db.queryOne("""
            SELECT g.owner_ref,g.owner_account,g.revision,g.disclosed_audience_revision,g.member_policy,
              a.revision,a.accounts,a.conflicted,a.valid_until
            FROM l2_welink_groups g
            LEFT JOIN l2_welink_group_audiences a ON a.group_ref=g.group_ref AND a.revision=g.disclosed_audience_revision
            WHERE g.group_ref=? AND g.session_workspace_ref IS NOT NULL AND g.disclosed_audience_revision IS NOT NULL
            """, rs -> toDisclosure(ref, rs), ref);
    }

    private Disclosure toDisclosure(String ref, java.sql.ResultSet rs) throws java.sql.SQLException {
        long disclosedRev = rs.getLong(4);
        MemberPolicy policy = MemberPolicy.parse(rs.getString(5), MemberPolicy.WHITELIST);
        if (disclosedRev == 0L) {
            return new Disclosure(ref, rs.getString(1), rs.getString(2), rs.getLong(3), policy, null);
        }
        long audienceRev = rs.getLong(6);
        String accounts = rs.getString(7);
        boolean conflicted = rs.getBoolean(8);
        long validUntil = rs.getLong(9);
        if (audienceRev <= 0 || accounts == null || conflicted || validUntil <= clock.millis()) {
            return null;
        }
        return new Disclosure(ref, rs.getString(1), rs.getString(2), rs.getLong(3), policy,
            new Audience(audienceRev, Json.read(accounts)));
    }

    private record Disclosure(String ref, String owner, String ownerAccount, long revision,
                              MemberPolicy memberPolicy, Audience audience) {}

    private record Audience(long revision, com.fasterxml.jackson.databind.JsonNode accounts) {
        boolean contains(String account) {
            for (var item : accounts) if (item.asText().equals(account)) return true;
            return false;
        }
    }

    private Audience currentAudience(String ref) {
        return db.queryOne("SELECT revision,accounts FROM l2_welink_group_audiences WHERE group_ref=? AND conflicted=0 AND valid_until>?",
            rs -> new Audience(rs.getLong(1), Json.read(rs.getString(2))), ref, clock.millis());
    }

    private static String groupRef(EntryConfig entry, String groupId) {
        return "wg-" + Digests.sha256(Json.write(Json.arr().add(entry.tenantRef()).add(entry.workspaceRef())
            .add(entry.entryRef()).add(entry.accountBindingEpoch()).add(groupId)));
    }

    private String requireOwner(EntryConfig entry, String ref, String owner) {
        String account = db.queryOne("""
            SELECT owner_account FROM l2_welink_groups WHERE group_ref=? AND entry_ref=? AND account_epoch=? AND owner_ref=?
            """, rs -> rs.getString(1), ref, entry.entryRef(), entry.accountBindingEpoch(), owner);
        if (account == null) throw denied("The WeLink group is unavailable to this holder");
        return account;
    }

    private void requireIdentity(EntryConfig entry, String account, String expected) {
        if (account == null || account.isBlank() || "host-welink".equals(account)) throw denied("A verified WeLink owner is required");
        var binding = directory.identity(entry.entryRef(), entry.accountBindingEpoch(), "USER", account);
        if (binding == null || !binding.callerRef().equals(expected)) throw denied("A verified WeLink owner is required");
    }

    private static void requireEnabled(EntryConfig entry) {
        if (!enabled(entry)) throw denied("WeLink group access is disabled for this entry");
    }

    private static ChannelContractException denied(String message) {
        return new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, message);
    }
}
