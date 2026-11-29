package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.netlivecowork.channel.contract.DeviceAccess;
import com.netlivecowork.channel.contract.IntakeAck;
import com.netlivecowork.channel.contract.ReceiptPacket;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.infra.Db;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ConnectorHubConcurrencyTest {

    @Test
    void concurrentWireSendsOnSingleConnectionAreSerialized() throws Exception {
        Path dbFile = Files.createTempDirectory("connector-conc-test").resolve("l3.db");
        Db db = Db.file(dbFile);
        ApplicationIntakePort intake = new ApplicationIntakePort() {
            @Override
            public CompletionStage<IntakeAck> receiveEvent(VerifiedBackendEvent event) {
                return CompletableFuture.completedFuture(IntakeAck.ok());
            }

            @Override
            public CompletionStage<IntakeAck> receiveReceipt(ReceiptPacket receipt) {
                return CompletableFuture.completedFuture(IntakeAck.ok());
            }
        };
        DeviceSecrets passThrough = new DeviceSecrets() {
            @Override
            public String seal(String plaintext) {
                return plaintext;
            }

            @Override
            public String open(String ciphertext) {
                return ciphertext;
            }
        };
        try (L3Module l3 = new L3Module(db, Clock.systemUTC(), L3Settings.defaults(), intake,
            ref -> "secret", null, passThrough)) {
            l3.registry().upsertService(new BackendService("svc-1", "tenant-1", "ws-1", "python",
                "http://127.0.0.1:17926", AccessType.CONNECTOR, "env:SVC", true, "dev-1"));
            DeviceAccess.Ticket ticket = l3.devices().issue(
                new DeviceAccess.Authorization("tenant-1", "ws-1", "req-1", "svc-1", "dev-1"));
            DeviceRegistry.Credential credential = l3.devices().redeem(ticket.ticket(), "x".repeat(40));

            AtomicInteger inSend = new AtomicInteger();
            AtomicBoolean overlapDetected = new AtomicBoolean();
            AtomicInteger sentCount = new AtomicInteger();
            ConnectorHub.Wire wire = new ConnectorHub.Wire() {
                @Override
                public void send(String text) throws IOException {
                    if (inSend.incrementAndGet() > 1) {
                        overlapDetected.set(true);
                    }
                    try {
                        Thread.sleep(5);
                        sentCount.incrementAndGet();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        inSend.decrementAndGet();
                    }
                }

                @Override
                public void close() {
                }
            };

            ConnectorHub.Connection conn = l3.connectors().open(credential.token(), wire);
            String pingFrame = Json.write(Json.obj().put("type", "ping").put("generation", conn.generation()));

            int threads = 8;
            CountDownLatch start = new CountDownLatch(1);
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                for (int i = 0; i < threads; i++) {
                    futures.add(CompletableFuture.runAsync(() -> {
                        try {
                            start.await(5, TimeUnit.SECONDS);
                            conn.receive(pingFrame);
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    }, pool));
                }
                start.countDown();
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
            }

            assertFalse(overlapDetected.get(), "wire.send() must never overlap on the same connection");
            assertEquals(1 + threads, sentCount.get());
        }
    }
}
