package com.netlivecowork.channel.l1.bridgeruntime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.json.Json;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Manages the Node.js {@code bridge-runtime-sidecar} child process and bidirectional NDJSON IPC.
 */
public final class BridgeRuntimeSidecarClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(BridgeRuntimeSidecarClient.class);

    public interface Transport {
        CompletableFuture<JsonNode> request(String method, ObjectNode payload, long timeoutMs);
        boolean isRunning();
        void close();
    }

    private final String nodeCommand;
    private final Path sidecarScript;
    private final BiFunction<String, JsonNode, JsonNode> requestHandler;
    private final BiConsumer<String, JsonNode> notificationHandler;
    private final Runnable onExit;

    private final AtomicLong nextId = new AtomicLong(1);
    private final Map<Long, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final ExecutorService dispatchPool = Executors.newVirtualThreadPerTaskExecutor();

    private volatile Process process;
    private volatile BufferedWriter stdinWriter;

    public BridgeRuntimeSidecarClient(String nodeCommand, Path sidecarScript,
                                      BiFunction<String, JsonNode, JsonNode> requestHandler,
                                      BiConsumer<String, JsonNode> notificationHandler,
                                      Runnable onExit) {
        this.nodeCommand = (nodeCommand == null || nodeCommand.isBlank()) ? "node" : nodeCommand;
        this.sidecarScript = sidecarScript;
        this.requestHandler = requestHandler;
        this.notificationHandler = notificationHandler;
        this.onExit = onExit;
    }

    public synchronized void start() {
        if (closed.get()) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "sidecar client is closed");
        }
        if (process != null && process.isAlive()) {
            return;
        }
        Path script = resolveSidecarScript(sidecarScript);
        if (script == null || !Files.isRegularFile(script)) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                "bridge-runtime-sidecar script not found: " + (sidecarScript == null ? "bridge-runtime-sidecar/sidecar.mjs" : sidecarScript));
        }
        try {
            ProcessBuilder pb = new ProcessBuilder(List.of(nodeCommand, script.toAbsolutePath().toString()));
            pb.directory(script.toAbsolutePath().getParent().toFile());
            pb.redirectErrorStream(false);
            Process started = pb.start();
            this.process = started;
            this.stdinWriter = new BufferedWriter(new OutputStreamWriter(started.getOutputStream(), StandardCharsets.UTF_8));
            startReaderThread(started);
            startStderrThread(started);
        } catch (IOException e) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                "Failed to spawn bridge-runtime-sidecar: " + e.getMessage());
        }
    }

    public boolean isRunning() {
        Process p = process;
        return p != null && p.isAlive() && !closed.get();
    }

    public CompletableFuture<JsonNode> request(String method, ObjectNode payload, long timeoutMs) {
        if (!isRunning()) {
            start();
        }
        long id = nextId.getAndIncrement();
        CompletableFuture<JsonNode> future = new CompletableFuture<>();
        pending.put(id, future);
        ObjectNode frame = Json.obj()
            .put("t", "req")
            .put("id", id)
            .put("m", method);
        frame.set("d", payload == null ? Json.obj() : payload);
        try {
            writeLine(Json.write(frame));
        } catch (IOException e) {
            pending.remove(id);
            future.completeExceptionally(new ChannelContractException(
                ChannelErrorCode.UNAVAILABLE, "Failed to write IPC request: " + e.getMessage()));
            return future;
        }
        if (timeoutMs > 0) {
            future.orTimeout(timeoutMs, TimeUnit.MILLISECONDS).whenComplete((res, err) -> {
                if (err != null) {
                    pending.remove(id);
                }
            });
        }
        return future;
    }

    private void writeLine(String line) throws IOException {
        synchronized (writeLock) {
            BufferedWriter writer = this.stdinWriter;
            if (writer == null) {
                throw new IOException("sidecar stdin is closed");
            }
            writer.write(line);
            writer.newLine();
            writer.flush();
        }
    }

    private void startReaderThread(Process p) {
        Thread.ofVirtual().name("bridge-sidecar-stdout").start(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String trimmed = line.trim();
                    if (trimmed.isEmpty()) continue;
                    handleLine(trimmed);
                }
            } catch (IOException e) {
                if (!closed.get()) {
                    log.warn("bridge-runtime-sidecar stdout closed: {}", e.getMessage());
                }
            } finally {
                failAllPending("bridge-runtime-sidecar process exited");
                if (!closed.get() && onExit != null) {
                    onExit.run();
                }
            }
        });
    }

    private void startStderrThread(Process p) {
        Thread.ofVirtual().name("bridge-sidecar-stderr").start(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(p.getErrorStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.isBlank()) {
                        log.warn("[bridge-sidecar stderr] {}", line);
                    }
                }
            } catch (IOException ignored) {
                // process ended
            }
        });
    }

    private void handleLine(String line) {
        JsonNode msg;
        try {
            msg = Json.read(line);
        } catch (RuntimeException e) {
            log.debug("Ignoring non-JSON line from sidecar: {}", line);
            return;
        }
        String type = msg.path("t").asText("");
        switch (type) {
            case "res" -> {
                long id = msg.path("id").asLong(-1);
                CompletableFuture<JsonNode> f = pending.remove(id);
                if (f == null) return;
                if (msg.path("ok").asBoolean(false)) {
                    f.complete(msg.path("d"));
                } else {
                    JsonNode err = msg.path("err");
                    String code = err.path("code").asText("internal_error");
                    String message = err.path("message").asText("Sidecar request failed");
                    f.completeExceptionally(new SidecarRpcException(code, message));
                }
            }
            case "req" -> {
                long id = msg.path("id").asLong(-1);
                String method = msg.path("m").asText("");
                JsonNode data = msg.path("d");
                dispatchPool.submit(() -> {
                    ObjectNode res = Json.obj().put("t", "res").put("id", id);
                    try {
                        JsonNode result = requestHandler.apply(method, data);
                        res.put("ok", true);
                        res.set("d", result == null ? Json.obj() : result);
                    } catch (Throwable t) {
                        res.put("ok", false);
                        String errCode = t instanceof SidecarRpcException sre ? sre.rpcCode() : "internal_error";
                        String errMsg = t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
                        log.warn("Sidecar provider request {} failed [{}]: {}", method, errCode, errMsg);
                        res.set("err", Json.obj()
                            .put("code", errCode)
                            .put("message", errMsg));
                    }
                    try {
                        writeLine(Json.write(res));
                    } catch (IOException ignored) {
                        // sidecar exited
                    }
                });
            }
            case "ntf" -> {
                String method = msg.path("m").asText("");
                JsonNode data = msg.path("d");
                dispatchPool.submit(() -> {
                    try {
                        if (notificationHandler != null) {
                            notificationHandler.accept(method, data);
                        }
                    } catch (Throwable t) {
                        log.warn("Error handling sidecar notification {}: {}", method, t.getMessage());
                    }
                });
            }
            default -> log.debug("Unknown sidecar frame type: {}", type);
        }
    }

    private void failAllPending(String reason) {
        for (var entry : pending.entrySet()) {
            if (pending.remove(entry.getKey(), entry.getValue())) {
                entry.getValue().completeExceptionally(
                    new ChannelContractException(ChannelErrorCode.UNAVAILABLE, reason));
            }
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        failAllPending("bridge-runtime-sidecar closed");
        Process p = this.process;
        this.process = null;
        synchronized (writeLock) {
            if (stdinWriter != null) {
                try {
                    stdinWriter.close();
                } catch (IOException ignored) {
                }
                stdinWriter = null;
            }
        }
        if (p != null) {
            p.destroy();
            try {
                if (!p.waitFor(2, TimeUnit.SECONDS)) {
                    p.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                p.destroyForcibly();
            }
        }
        dispatchPool.shutdownNow();
    }

    /** Check managed-entry prerequisites once at startup, without logging in or starting a connection. */
    public static boolean runtimeAvailable(String nodeCommand, Path script) {
        if (script == null || !Files.isRegularFile(script)) return false;
        Process probe = null;
        try {
            probe = new ProcessBuilder(nodeCommand, "--input-type=module", "-e",
                "if (+process.versions.node.split('.')[0] < 22) process.exit(1); await import('@wecode/bridge-runtime-sdk')")
                .directory(script.toAbsolutePath().getParent().toFile())
                .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD).start();
            return probe.waitFor(3, TimeUnit.SECONDS) && probe.exitValue() == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            if (probe != null && probe.isAlive()) probe.destroyForcibly();
        }
    }

    public static Path resolveSidecarScript(Path configured) {
        if (configured != null && Files.isRegularFile(configured)) {
            return configured;
        }
        String envPath = System.getenv("CHANNEL_WELINK_SIDECAR_SCRIPT");
        if (envPath != null && !envPath.isBlank()) {
            try {
                Path p = Path.of(envPath.trim());
                if (Files.isRegularFile(p)) return p;
            } catch (java.nio.file.InvalidPathException invalid) {
                return null;
            }
        }
        List<Path> candidates = List.of(
            Path.of("bridge-runtime-sidecar", "sidecar.mjs"),
            Path.of("..", "bridge-runtime-sidecar", "sidecar.mjs"),
            Path.of(System.getProperty("user.dir", "."), "bridge-runtime-sidecar", "sidecar.mjs")
        );
        for (Path candidate : candidates) {
            if (Files.isRegularFile(candidate)) {
                return candidate.toAbsolutePath().normalize();
            }
        }
        return configured;
    }

    public static final class SidecarRpcException extends RuntimeException {
        private final String rpcCode;

        public SidecarRpcException(String rpcCode, String message) {
            super(message);
            this.rpcCode = rpcCode == null ? "internal_error" : rpcCode;
        }

        public String rpcCode() {
            return rpcCode;
        }
    }
}
