package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.infra.*;
import java.time.*;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.Base64;

/** Authoritative single-instance device credentials, enrollment and monotonically increasing generations. */
public final class DeviceRegistry {
    public record Credential(String deviceRef, String token) {}
    private final Db db;
    private final Clock clock;
    private final BackendRegistry backends;
    private final DeviceSecrets secrets;
    DeviceRegistry(Db db, Clock clock, BackendRegistry backends, DeviceSecrets secrets) {
        this.db=db; this.clock=clock; this.backends=backends; this.secrets=secrets;
    }
    public DeviceAccess.Ticket issue(DeviceAccess.Authorization grant) {
        BackendService service=backends.service(grant.serviceRef());
        if(service==null || !service.enabled() || service.accessType()!=AccessType.CONNECTOR
            || !service.deviceRef().equals(grant.deviceRef()) || !service.tenantRef().equals(grant.tenantRef())
            || !service.workspaceRef().equals(grant.workspaceRef()))
            throw denied("Enrollment does not match the trusted connector service");
        // Fail before creating a ticket if protected exchange recovery cannot be supplied.
        secrets.open(secrets.seal("device-enrollment-protection-check"));
        String ticket=random(); Instant expires=clock.instant().plusSeconds(300);
        db.tx(c->{
            if(db.queryOne("SELECT request_id FROM connector_enrollments WHERE request_id=?",rs->rs.getString(1),grant.requestId())!=null)
                throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,"Enrollment was already issued; no second ticket is created");
            db.update("""
                INSERT INTO connector_devices(device_ref,tenant_ref,workspace_ref) VALUES(?,?,?) ON CONFLICT DO NOTHING
                """,
                grant.deviceRef(),grant.tenantRef(),grant.workspaceRef());
            var domain=db.queryOne("SELECT tenant_ref,workspace_ref FROM connector_devices WHERE device_ref=?",
                rs->java.util.List.of(rs.getString(1),rs.getString(2)),grant.deviceRef());
            if(!domain.get(0).equals(grant.tenantRef())||!domain.get(1).equals(grant.workspaceRef()))
                throw denied("Device belongs to another trusted resource domain");
            Long epoch=db.queryOne("SELECT credential_epoch FROM connector_devices WHERE device_ref=?",rs->rs.getLong(1),grant.deviceRef());
            db.update("INSERT INTO connector_enrollments(request_id,device_ref,ticket_digest,credential_epoch,expires_at) VALUES(?,?,?,?,?)",
                grant.requestId(),grant.deviceRef(),Digests.sha256(ticket),epoch,expires);
            return null;
        });
        return new DeviceAccess.Ticket(grant.deviceRef(),ticket,expires);
    }
    public Credential redeem(String ticket,String exchangeSecret) {
        if(ticket==null || ticket.length()<32 || exchangeSecret==null || exchangeSecret.length()<32 || exchangeSecret.length()>256)
            throw denied("A valid original enrollment exchange is required");
        return db.tx(c->{
            var row=db.queryOne("SELECT * FROM connector_enrollments WHERE ticket_digest=?",rs-> new Enrollment(
                rs.getString("device_ref"),rs.getLong("credential_epoch"),Instant.parse(rs.getString("expires_at")),
                rs.getString("exchange_digest"),rs.getString("protected_token")),Digests.sha256(ticket));
            if(row==null || !row.expires().isAfter(clock.instant()))throw denied("Enrollment is invalid or expired");
            String exchange=Digests.sha256(exchangeSecret);
            Long epoch=db.queryOne("SELECT credential_epoch FROM connector_devices WHERE device_ref=?",rs->rs.getLong(1),row.device());
            if(row.exchange()!=null) {
                Integer revoked=db.queryOne("SELECT revoked FROM connector_devices WHERE device_ref=?",rs->rs.getInt(1),row.device());
                if(!constant(row.exchange(),exchange) || epoch!=row.epoch()+1 || revoked!=0)throw denied("Enrollment exchange cannot be reused");
                return new Credential(row.device(),secrets.open(row.protectedToken()));
            }
            if(epoch!=row.epoch() || backends.deviceServices(row.device()).isEmpty())throw denied("Enrollment is no longer current");
            String token=random();String protectedToken=secrets.seal(token);
            db.update("UPDATE connector_devices SET token_digest=?,credential_epoch=credential_epoch+1,revoked=0 WHERE device_ref=?",
                Digests.sha256(token),row.device());
            db.update("UPDATE connector_enrollments SET exchange_digest=?,protected_token=? WHERE ticket_digest=?",
                exchange,protectedToken,Digests.sha256(ticket));
            return new Credential(row.device(),token);
        });
    }

    /** Self-service zero-config enrollment after W3 JWT verification at the app boundary. */
    public Credential autoEnroll(String serviceRef, String deviceRef, String tenantRef, String workspaceRef) {
        BackendService service = backends.service(serviceRef);
        if (service == null || !service.enabled() || service.accessType() != AccessType.CONNECTOR
                || !deviceRef.equals(service.deviceRef())
                || !tenantRef.equals(service.tenantRef()) || !workspaceRef.equals(service.workspaceRef())) {
            throw denied("Auto-enrollment does not match the trusted connector service");
        }
        String token = random();
        db.tx(c -> {
            db.update("""
                INSERT INTO connector_devices(device_ref,tenant_ref,workspace_ref) VALUES(?,?,?) ON CONFLICT DO NOTHING
                """, deviceRef, tenantRef, workspaceRef);
            var domain = db.queryOne("SELECT tenant_ref,workspace_ref,revoked FROM connector_devices WHERE device_ref=?",
                rs -> java.util.List.of(rs.getString(1), rs.getString(2), Integer.toString(rs.getInt(3))), deviceRef);
            if (!domain.get(0).equals(tenantRef) || !domain.get(1).equals(workspaceRef)) {
                throw denied("Device belongs to another trusted resource domain");
            }
            if (!"0".equals(domain.get(2))) {
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                    "Device has been revoked by an administrator");
            }
            db.update("UPDATE connector_devices SET token_digest=?,credential_epoch=credential_epoch+1 WHERE device_ref=? AND revoked=0",
                Digests.sha256(token), deviceRef);
            return null;
        });
        return new Credential(deviceRef, token);
    }
    public String authenticate(String token) {
        if(token==null || token.length()>256)throw denied("Device authentication is required");
        String device=db.queryOne("SELECT device_ref FROM connector_devices WHERE token_digest=? AND revoked=0",
            rs->rs.getString(1),Digests.sha256(token));
        if(device==null || backends.deviceServices(device).isEmpty())throw denied("Device authentication failed");
        return device;
    }
    long connect(String token) {
        return db.tx(c->{String device=authenticate(token);
            db.update("UPDATE connector_devices SET generation=generation+1 WHERE device_ref=?",device);
            return db.queryOne("SELECT generation FROM connector_devices WHERE device_ref=?",rs->rs.getLong(1),device);});
    }
    boolean current(String device,String token,long generation) {
        return db.queryOne("SELECT device_ref FROM connector_devices WHERE device_ref=? AND token_digest=? AND generation=? AND revoked=0",
            rs->rs.getString(1),device,Digests.sha256(token),generation)!=null;
    }
    void requireScope(String device,String tenant,String workspace){
        if(db.queryOne("SELECT device_ref FROM connector_devices WHERE device_ref=? AND tenant_ref=? AND workspace_ref=?",
            rs->rs.getString(1),device,tenant,workspace)==null)
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Device does not belong to this management scope");
    }
    boolean permitsOriginal(String serviceRef,Instant packetCreatedAt){
        String barrier=db.queryOne("SELECT revoked_before FROM backend_services WHERE service_ref=?",rs->rs.getString(1),serviceRef);
        return barrier==null || packetCreatedAt.isAfter(Instant.parse(barrier));
    }
    public void revoke(String device) {
        db.tx(c->{
            Instant now=clock.instant();
            db.update("UPDATE connector_devices SET revoked=1,credential_epoch=credential_epoch+1,generation=generation+1 WHERE device_ref=?",device);
            for(BackendService service:backends.allDeviceServices(device)){
                db.update("UPDATE backend_services SET revoked_before=? WHERE service_ref=?", now, service.serviceRef());
                // Only authoritative, provably unsent rows can be closed. Accepted/unknown retain reconciliation.
                db.update("""
                    UPDATE dispatches SET phase='CLOSED', tenant_ref=COALESCE(tenant_ref,?),
                      workspace_ref=COALESCE(workspace_ref,?), closed_at=COALESCE(closed_at,?), updated_at=?
                    WHERE service_ref=? AND phase IN ('REGISTERED','NOT_SENT')
                    """, service.tenantRef(), service.workspaceRef(), now, now, service.serviceRef());
            }
            return null;
        });
    }
    public boolean revoked(String device) {
        Integer value=db.queryOne("SELECT revoked FROM connector_devices WHERE device_ref=?",rs->rs.getInt(1),device);
        return value!=null && value!=0;
    }
    private record Enrollment(String device,long epoch,Instant expires,String exchange,String protectedToken) {}
    private static String random() {byte[] raw=new byte[32];new SecureRandom().nextBytes(raw);return Base64.getUrlEncoder().withoutPadding().encodeToString(raw);}
    private static boolean constant(String a,String b){return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8),b.getBytes(StandardCharsets.UTF_8));}
    private static ChannelContractException denied(String text){return new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,text);}
}
