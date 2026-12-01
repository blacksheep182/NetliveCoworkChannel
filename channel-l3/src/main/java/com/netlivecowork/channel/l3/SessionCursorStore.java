package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.infra.Db;
import java.time.Instant;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Per-(service_ref, session_id, resource_epoch) durable event cursor & gap calibration store.
 * Guarantees monotonic cursor advancement inside the ingest transaction and records gaps on
 * CURSOR_EXPIRED instead of silently skipping to snapshot head.
 */
public final class SessionCursorStore {
    public static final String STATE_OK = "OK";
    public static final String STATE_CALIBRATION_REQUIRED = "CALIBRATION_REQUIRED";
    private static final Pattern CURSOR_PATTERN = Pattern.compile("^d:([0-9]{1,18})$");

    public record CursorState(
        String serviceRef,
        String sessionId,
        long resourceEpoch,
        String committedCursor,
        String gapState,
        String gapDetail
    ) {
        public boolean needsCalibration() {
            return STATE_CALIBRATION_REQUIRED.equals(gapState);
        }
    }

    private final Db db;

    public SessionCursorStore(Db db) {
        this.db = db;
    }

    public static long parseSeq(String cursor) {
        if (cursor == null) {
            throw new IllegalArgumentException("Cursor must not be null");
        }
        Matcher m = CURSOR_PATTERN.matcher(cursor);
        if (!m.matches()) {
            throw new IllegalArgumentException("Invalid durable cursor: " + cursor);
        }
        return Long.parseLong(m.group(1));
    }

    public CursorState load(String serviceRef, String sessionId, long resourceEpoch) {
        CursorState existing = db.queryOne("""
            SELECT committed_cursor, gap_state, gap_detail
            FROM session_event_cursors
            WHERE service_ref=? AND session_id=? AND resource_epoch=?
            """, rs -> new CursorState(serviceRef, sessionId, resourceEpoch,
            rs.getString(1), rs.getString(2), rs.getString(3)),
            serviceRef, sessionId, resourceEpoch);
        return existing != null
            ? existing
            : new CursorState(serviceRef, sessionId, resourceEpoch, "d:0", STATE_OK, null);
    }

    /** Advance committed cursor monotonically inside the caller's active SQLite transaction. */
    public CursorState advanceInTx(String serviceRef, String sessionId, long resourceEpoch, String candidateCursor) {
        long candidateSeq = parseSeq(candidateCursor);
        CursorState current = load(serviceRef, sessionId, resourceEpoch);
        long currentSeq = parseSeq(current.committedCursor());
        String next = candidateSeq > currentSeq ? candidateCursor : current.committedCursor();
        String now = Instant.now().toString();
        db.update("""
            INSERT INTO session_event_cursors(service_ref, session_id, resource_epoch, committed_cursor, gap_state, gap_detail, updated_at)
            VALUES(?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(service_ref, session_id, resource_epoch) DO UPDATE SET
              committed_cursor=excluded.committed_cursor,
              updated_at=excluded.updated_at
            """, serviceRef, sessionId, resourceEpoch, next, current.gapState(), current.gapDetail(), now);
        return new CursorState(serviceRef, sessionId, resourceEpoch, next, current.gapState(), current.gapDetail());
    }

    /** Record CURSOR_EXPIRED gap and enter calibration state WITHOUT advancing committed_cursor to head. */
    public CursorState markGap(String serviceRef, String sessionId, long resourceEpoch, String detail) {
        String now = Instant.now().toString();
        return db.tx(c -> {
            CursorState current = load(serviceRef, sessionId, resourceEpoch);
            db.update("""
                INSERT INTO session_event_cursors(service_ref, session_id, resource_epoch, committed_cursor, gap_state, gap_detail, updated_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(service_ref, session_id, resource_epoch) DO UPDATE SET
                  gap_state=excluded.gap_state,
                  gap_detail=excluded.gap_detail,
                  updated_at=excluded.updated_at
                """, serviceRef, sessionId, resourceEpoch, current.committedCursor(),
                STATE_CALIBRATION_REQUIRED, detail, now);
            return new CursorState(serviceRef, sessionId, resourceEpoch,
                current.committedCursor(), STATE_CALIBRATION_REQUIRED, detail);
        });
    }

    /** Clear gap after explicit calibration and set the verified cursor. */
    public CursorState clearGap(String serviceRef, String sessionId, long resourceEpoch, String calibratedCursor) {
        parseSeq(calibratedCursor);
        String now = Instant.now().toString();
        return db.tx(c -> {
            db.update("""
                INSERT INTO session_event_cursors(service_ref, session_id, resource_epoch, committed_cursor, gap_state, gap_detail, updated_at)
                VALUES(?, ?, ?, ?, ?, NULL, ?)
                ON CONFLICT(service_ref, session_id, resource_epoch) DO UPDATE SET
                  committed_cursor=excluded.committed_cursor,
                  gap_state=excluded.gap_state,
                  gap_detail=NULL,
                  updated_at=excluded.updated_at
                """, serviceRef, sessionId, resourceEpoch, calibratedCursor, STATE_OK, now);
            return new CursorState(serviceRef, sessionId, resourceEpoch, calibratedCursor, STATE_OK, null);
        });
    }
}
