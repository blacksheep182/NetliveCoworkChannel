package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelDelivery;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelMessage;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.Correlation;
import com.netlivecowork.channel.contract.EventOrder;
import com.netlivecowork.channel.contract.EventPacket;
import com.netlivecowork.channel.contract.EventPayload;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.FileMetadata;
import com.netlivecowork.channel.contract.Layer;
import com.netlivecowork.channel.contract.PacketContext;
import com.netlivecowork.channel.contract.Producer;
import com.netlivecowork.channel.contract.adapter.ActivationResult;
import com.netlivecowork.channel.contract.adapter.AdapterCapabilities;
import com.netlivecowork.channel.contract.adapter.AdapterConfig;
import com.netlivecowork.channel.contract.adapter.AdapterDescriptor;
import com.netlivecowork.channel.contract.adapter.AdapterFactory;
import com.netlivecowork.channel.contract.adapter.AdapterInstance;
import com.netlivecowork.channel.contract.adapter.AdapterInstanceConfig;
import com.netlivecowork.channel.contract.adapter.ConnectionPolicy;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.adapter.LifecycleMode;
import com.netlivecowork.channel.contract.adapter.StopReason;
import com.netlivecowork.channel.contract.adapter.ValidationResult;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.contract.port.AdapterCatalog;
import com.netlivecowork.channel.contract.port.AdapterHost;
import com.netlivecowork.channel.l2.store.DeliveryRepository;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EntryRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.Test;

class HostFacilitiesSecurityTest {

    @Test
    void staleHostGenerationIsRejectedAndCrossDeliveryFileReadIsDenied() {
        TestModule t = new TestModule();
        try {
            EntryConfig entry = t.createEntry();
            AdapterHost host = t.adapter.host;

            t.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "dest-1", entry.tenantRef(), entry.workspaceRef(), entry.entryRef(),
                entry.accountBindingEpoch(), "caller-1", "USER", "alice", "PERSONAL", 1L,
                Json.obj().put("conversation", "c1")));
            String allowedFile = t.module.directory().ensureFile(entry.tenantRef(), entry.workspaceRef(),
                "target-1", "backend-f1", new FileMetadata("a.txt", "text/plain", 4L));
            String otherFile = t.module.directory().ensureFile(entry.tenantRef(), entry.workspaceRef(),
                "target-2", "backend-f2", new FileMetadata("b.txt", "text/plain", 4L));

            EventPacket event = new EventPacket("1", "evt-1", EventType.MESSAGE_READY,
                Instant.parse("2026-01-01T00:00:00Z"), Correlation.of("flow-1"),
                new PacketContext(entry.tenantRef(), entry.workspaceRef(), "target-1", "op-1", "task-1"),
                new Producer(Layer.L2, "test"), new EventSource("agent-1", "src-1"),
                Instant.parse("2026-01-01T00:00:00Z"), new EventOrder("1", 1L),
                new EventPayload.MessageReady(new ChannelMessage("msg-1",
                    List.of(new ContentPart.FilePart("p1", allowedFile)), null)));
            ChannelDelivery delivery = new ChannelDelivery("1", "del-1", event,
                new ChannelDelivery.Routing(entry.entryRef(), "dest-1", 1L),
                new ChannelDelivery.Presentation("target-1", null, null), List.of());
            t.module.deliveries().insertDelivery(new DeliveryRepository.DeliveryRow(
                "del-1", entry.tenantRef(), entry.workspaceRef(), entry.entryRef(), "dest-1", 1L, "evt-1",
                Json.write(PacketJson.enc(delivery)), DeliveryRepository.DeliveryStatus.PENDING, 0,
                null, null, null, null, null));
            t.module.deliveries().addRelation(new DeliveryRepository.RelationRow(
                "del-1", DeliveryRepository.RelationType.REPLY, "rel-1", 1L, "caller-1", true));

            // Cross-delivery / cross-target file read must be denied.
            CompletionException denied = assertThrows(CompletionException.class,
                () -> host.files().read(otherFile, "del-1").toCompletableFuture().join());
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, ((ChannelContractException) denied.getCause()).code());

            // After host generation bumps, destination resolution and file access on the old host must fail.
            t.module.entries().bumpGeneration(entry.entryRef());
            CompletionException staleDest = assertThrows(CompletionException.class,
                () -> host.destinations().resolve("dest-1", 1L).toCompletableFuture().join());
            assertEquals(ChannelErrorCode.AUTH_REQUIRED, ((ChannelContractException) staleDest.getCause()).code());

            CompletionException staleFile = assertThrows(CompletionException.class,
                () -> host.files().read(allowedFile, "del-1").toCompletableFuture().join());
            assertEquals(ChannelErrorCode.AUTH_REQUIRED, ((ChannelContractException) staleFile.getCause()).code());
        } finally {
            t.module.close();
        }
    }

    @Test
    void accountMismatchDuringActivationKeepsEntryBlocked() {
        AdapterCapabilities caps = new AdapterCapabilities(LifecycleMode.PASSIVE, true, false, false, false,
            AdapterCapabilities.Files.none(), null);
        AdapterFactory mismatchFactory = new AdapterFactory() {
            @Override
            public AdapterDescriptor describe() {
                return new AdapterDescriptor("mismatch", "Mismatch", "1.0.0", List.of("1"), List.of(1),
                    Json.obj(), Json.obj(), caps, Set.of(LifecycleMode.PASSIVE));
            }

            @Override
            public ValidationResult validateConfig(AdapterConfig config) {
                return ValidationResult.ok();
            }

            @Override
            public AdapterInstance create(AdapterInstanceConfig config, AdapterHost host) {
                return new AdapterInstance() {
                    @Override
                    public String entryRef() {
                        return config.entryRef();
                    }

                    @Override
                    public CompletionStage<ActivationResult> activate() {
                        return CompletableFuture.completedFuture(new ActivationResult(caps, "wrong-account"));
                    }

                    @Override
                    public CompletionStage<Void> deactivate(StopReason reason) {
                        return CompletableFuture.completedFuture(null);
                    }
                };
            }
        };

        TestModule t = new TestModule(false);
        AdapterCatalog catalog = new AdapterCatalog() {
            @Override
            public List<AdapterDescriptor> descriptors() {
                return List.of(mismatchFactory.describe());
            }

            @Override
            public AdapterFactory factory(String type) {
                return "mismatch".equals(type) ? mismatchFactory : null;
            }

            @Override
            public AdapterDescriptor descriptor(String type) {
                return "mismatch".equals(type) ? mismatchFactory.describe() : null;
            }
        };
        try (L2Module module = new L2Module(t.db, t.clock, TestModule.settings(), catalog, t.backend, null)) {
            EntryConfig entry = new EntryConfig(TestModule.TENANT, TestModule.WORKSPACE, "entry-mismatch", "Mismatch",
                "mismatch", 1, 1L, 1L, true, Json.obj(), Map.of(), ConnectionPolicy.defaults(), "default");
            module.management().createEntry(entry, "expected-account");
            module.connections().startEntry("entry-mismatch");

            assertEquals(EntryRepository.ConnectionState.BLOCKED,
                module.entries().runtime("entry-mismatch").state());
            assertEquals(0, module.connections().activeEntries().size());
        } finally {
            t.module.close();
        }
    }
}
