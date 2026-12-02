/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.snapshot;

import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobRegister;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.common.blobstore.ConditionalBlobContainer;
import org.opensearch.common.settings.Settings;
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.metadata.RegisterMap;
import org.opensearch.serverless.repository.SnapshotPaths;
import org.opensearch.serverless.repository.SnapshotRecord;
import org.opensearch.serverless.store.CommitManifest;
import org.opensearch.serverless.store.SegmentPublisher;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/** The steps a restore writes with: a restored index's descriptor, its shards' copy, its restore mark cleared, and its removal. */
final class RestoreCopy {

    private RestoreCopy() {}

    /** Clears the restore mark of an index this restore created, refusing if the index was deleted or replaced meanwhile. */
    static void unmark(MetadataPlane metadata, IndexDescriptor marked) throws IOException {
        for (int attempt = 0; attempt < 3; attempt++) {
            // One register read gives both the descriptor and the generation the swap is conditional on.
            final Optional<org.opensearch.serverless.metadata.DescriptorStore.Versioned> current = metadata.descriptors()
                .getVersioned(marked.name());
            if (current.isEmpty() || current.get().descriptor().uuid().equals(marked.uuid()) == false) {
                throw new IOException("index [" + marked.name() + "] was deleted while it was being restored");
            }
            final IndexDescriptor read = current.get().descriptor();
            final Settings.Builder unmarked = Settings.builder().put(read.extraSettings());
            unmarked.remove(IndexDescriptor.RESTORE_IN_PROGRESS_SETTING);
            if (metadata.updateDescriptor(read.withSettings(unmarked.build()), current.get().generation()).isPresent()) {
                return;
            }
        }
        throw new IOException("index [" + marked.name() + "] kept changing while its restore mark was being cleared");
    }

    /** The descriptor a restored index is created with: the captured settings, shards and layout, under a fresh uuid. */
    static IndexDescriptor targetDescriptor(
        MetadataPlane metadata,
        SnapshotRecord.SnapshottedIndex capturedIndex,
        String target,
        boolean marked
    ) throws IOException {
        // The settings the index had when it was captured, restored with it: the analyzers a mapping
        // names live there, and a restored index without them could neither index nor search.
        Settings settings = SnapshotBlobs.restorableSettings(capturedIndex.settings());
        if (marked) {
            settings = Settings.builder().put(settings).put(IndexDescriptor.RESTORE_IN_PROGRESS_SETTING, "true").build();
        }
        IndexDescriptor restoredDescriptor = new IndexDescriptor(
            target,
            UUIDs.randomBase64UUID(),
            capturedIndex.numberOfShards(),
            capturedIndex.mapping(),
            settings
        ).createdAt(metadata.clock().getAsLong(), org.opensearch.Version.CURRENT.id);
        // An index created with a shard mode routes by its unit layout; restored without it, its
        // documents would be looked for in the wrong units.
        final org.opensearch.serverless.routing.UnitLayout layout = SnapshotBlobs.layoutOf(capturedIndex.settings());
        if (layout != null) {
            restoredDescriptor = restoredDescriptor.withLayout(layout);
        }
        return restoredDescriptor;
    }

    /** Copies one captured index's shards into its restored index and lands each manifest; returns how many landed. */
    static int copyIndex(
        MetadataPlane metadata,
        SnapshotRecord record,
        String original,
        IndexDescriptor restoredDescriptor,
        org.opensearch.common.CheckedRunnable<IOException> beforeEachFile
    ) throws Exception {
        final BlobStore blobStore = metadata.blobStore();
        final SnapshotRecord.SnapshottedIndex capturedIndex = record.indices().get(original);
        final String target = restoredDescriptor.name();
        final String newUuid = restoredDescriptor.uuid();
        int shardsRestored = 0;
        for (Map.Entry<Integer, CommitManifest> shard : capturedIndex.shards().entrySet()) {
            beforeEachFile.run();
            final BlobPath sourceBase = record.shallow()
                ? RegisterMap.shardData(metadata.basePath(), original, capturedIndex.uuid(), shard.getKey())
                : SnapshotPaths.snapshotShardData(metadata.basePath(), record, original, shard.getKey());
            final BlobPath destBase = RegisterMap.shardData(metadata.basePath(), target, newUuid, shard.getKey());
            final CommitManifest restored = SnapshotBlobs.copyShardBlobs(blobStore, sourceBase, destBase, shard.getValue(), beforeEachFile);
            // Entered before the manifest lands, with a digest that rules nothing out: a restored index holds
            // documents no writer marked, and an entry a deleted index left under the name would otherwise
            // let a search rule the restored documents out -- or leave the index off a pattern's name list.
            metadata.rollups()
                .widen(
                    target,
                    newUuid,
                    capturedIndex.numberOfShards(),
                    shard.getKey(),
                    org.opensearch.serverless.store.PruningDigest.EMPTY
                );
            // The manifest lands only if nothing has published on the new index yet. A writer that
            // activated the shard between the descriptor's creation and this swap has already
            // published a commit of its own, and the restored commit must not be reported as in
            // place when it is not.
            final var landed = ConditionalBlobContainer.of(blobStore.blobContainer(destBase))
                .compareAndSwapRegister(SegmentPublisher.MANIFEST, BlobRegister.ABSENT_GENERATION, restored.toBytes());
            if (landed.applied() == false) {
                throw new SnapshotHandler.RestoreConflictException(target, shard.getKey());
            }
            shardsRestored++;
        }
        return shardsRestored;
    }

    static void deleteCreated(MetadataPlane metadata, Map<String, String> created, Throwable e) {
        for (Map.Entry<String, String> target : created.entrySet()) {
            try {
                metadata.deleteIndex(target.getKey(), target.getValue());
            } catch (Exception cleanup) {
                e.addSuppressed(cleanup);
            }
        }
    }
}
