package com.netlivecowork.channel.infra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class DbTest {

    @Test
    void caughtNestedTransactionFailureMarksOuterTransactionRollbackOnly() throws Exception {
        Path file = Files.createTempDirectory("db-test").resolve("test.db");
        try (Db db = Db.file(file)) {
            db.ddl("CREATE TABLE items(id TEXT PRIMARY KEY)");

            assertThrows(DbException.class, () -> db.tx(outer -> {
                db.update("INSERT INTO items(id) VALUES(?)", "outer-1");
                try {
                    db.tx(inner -> {
                        db.update("INSERT INTO items(id) VALUES(?)", "inner-1");
                        throw new IllegalStateException("boom");
                    });
                } catch (IllegalStateException ignored) {
                    // Swallowed by outer caller; Db must still refuse commit.
                }
                return null;
            }));

            assertEquals(0, db.query("SELECT id FROM items", rs -> rs.getString(1)).size());
        }
    }

    @Test
    void concurrentFileWritesAndUserVersionWorkSafely() throws Exception {
        Path file = Files.createTempDirectory("db-conc-test").resolve("test.db");
        try (Db db = Db.file(file)) {
            assertEquals(0, db.userVersion());
            db.setUserVersion(2);
            assertEquals(2, db.userVersion());

            db.ddl("CREATE TABLE counters(id INTEGER PRIMARY KEY)");
            int workers = 8;
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
                for (int i = 0; i < workers; i++) {
                    int id = i;
                    futures.add(CompletableFuture.runAsync(() ->
                        db.update("INSERT INTO counters(id) VALUES(?)", id), pool));
                }
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
            }
            assertEquals(workers, db.query("SELECT id FROM counters", rs -> rs.getInt(1)).size());
        }
    }
}
