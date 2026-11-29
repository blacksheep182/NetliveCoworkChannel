package com.netlivecowork.channel.l2.store;

import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import java.util.List;

/** Receiver ledger survives host replacement; expired bodies retain custody tombstones. */
public final class InboxRepository {
    private final Db db;
    public InboxRepository(Db db) { this.db = db; }
    public record Item(long seq, String mailbox, String delivery, String receipt, String body, String expiry) {}
    public record Consumer(String ref, String mailbox, long received, long baseline) {}
    public record Cursor(String consumer, long start, long end, long baseline, boolean resync, String expiry) {}
    private Item map(java.sql.ResultSet r) throws java.sql.SQLException {
        return new Item(r.getLong("seq"),r.getString("mailbox"),r.getString("delivery_id"),r.getString("receipt_ref"),r.getString("body"),r.getString("expires_at"));
    }
    public Item find(String delivery) { return db.queryOne("SELECT * FROM l2_delivery_inbox WHERE delivery_id=?",this::map,delivery); }
    public void append(String mailbox,String delivery,String receipt,String body,String now,String expiry) {
        db.update("INSERT INTO l2_delivery_inbox(mailbox,delivery_id,receipt_ref,body,accepted_at,expires_at) VALUES(?,?,?,?,?,?)",mailbox,delivery,receipt,body,now,expiry);
    }
    public List<Item> items(String mailbox,long after,int limit) {
        return db.query("SELECT * FROM l2_delivery_inbox WHERE mailbox=? AND seq>? ORDER BY seq LIMIT ?",this::map,mailbox,after,limit);
    }
    public long expiredThrough(String mailbox,String now) {
        Long n=db.queryOne("SELECT MAX(seq) FROM l2_delivery_inbox WHERE mailbox=? AND (body IS NULL OR expires_at<=?)",r->r.getLong(1),mailbox,now);
        return n==null?0:n;
    }
    public long count(String mailbox) { return db.queryOne("SELECT COUNT(*) FROM l2_delivery_inbox WHERE mailbox=? AND body IS NOT NULL",r->r.getLong(1),mailbox); }
    public void expire(String now) { db.update("UPDATE l2_delivery_inbox SET body=NULL WHERE expires_at<=? AND body IS NOT NULL",now); }
    public Consumer consumer(String mailbox,String key,String ref) {
        db.update("INSERT OR IGNORE INTO l2_inbox_consumers(ref,mailbox,client_key) VALUES(?,?,?)",ref,mailbox,key);
        return db.queryOne("SELECT * FROM l2_inbox_consumers WHERE mailbox=? AND client_key=?",this::consumer,mailbox,key);
    }
    private Consumer consumer(java.sql.ResultSet r) throws java.sql.SQLException {
        return new Consumer(r.getString("ref"),r.getString("mailbox"),r.getLong("received"),r.getLong("baseline"));
    }
    public Consumer consumer(String ref) { return db.queryOne("SELECT * FROM l2_inbox_consumers WHERE ref=?",this::consumer,ref); }
    public Cursor cursor(String token) {
        return db.queryOne("SELECT payload,expires_at FROM l2_kv_store WHERE kind='INBOX_CUR' AND k1=? AND k2='' AND k3=''", r -> {
            var n = Json.read(r.getString("payload"));
            return new Cursor(n.path("consumer").asText(), n.path("start").asLong(), n.path("end").asLong(),
                n.path("baseline").asLong(), n.path("resync").asBoolean(), r.getString("expires_at"));
        }, token);
    }
    public void cursor(String token,Cursor c) {
        String json = Json.write(Json.obj().put("consumer", c.consumer()).put("start", c.start())
            .put("end", c.end()).put("baseline", c.baseline()).put("resync", c.resync()));
        db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('INBOX_CUR',?,'','',0,NULL,?,?)",
            token, json, c.expiry());
    }
    public void received(Consumer c,long position) { db.update("UPDATE l2_inbox_consumers SET received=MAX(received,?) WHERE ref=?",position,c.ref()); }
    public void baseline(Consumer c,long position,String now) {
        db.update("INSERT OR REPLACE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('INBOX_GAP',?,?,?,0,NULL,?,NULL)",
            c.ref(), now+":"+position, "", c.received()+":"+position);
        db.update("UPDATE l2_inbox_consumers SET baseline=?,received=? WHERE ref=?",position,position,c.ref());
    }
    public void issued(String consumer,String delivery) { db.update("INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('INBOX_ISS',?,?,'',0,NULL,NULL,NULL)",consumer,delivery); }
    public boolean wasIssued(String consumer,String delivery) { return db.queryOne("SELECT 1 FROM l2_kv_store WHERE kind='INBOX_ISS' AND k1=? AND k2=? AND k3=''",r->true,consumer,delivery)!=null; }
    public void markRead(String mailbox,String delivery,String now) { db.update("INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('INBOX_READ',?,?,'',0,NULL,?,NULL)",mailbox,delivery,now); }
    public String readAt(String mailbox,String delivery) { return db.queryOne("SELECT payload FROM l2_kv_store WHERE kind='INBOX_READ' AND k1=? AND k2=? AND k3=''",r->r.getString(1),mailbox,delivery); }
}
