/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.serverless.snapshot;

import org.opensearch.Version;
import org.opensearch.common.UUIDs;
import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.BlobStore;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.rest.BytesRestResponse;
import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.serverless.metadata.IndexAlreadyExistsException;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.metadata.RegisterMap;
import org.opensearch.serverless.node.NodeContext;
import org.opensearch.serverless.repository.RepositoryDescriptor;
import org.opensearch.serverless.repository.RepositoryMissingException;
import org.opensearch.serverless.repository.SnapshotAlreadyExistsException;
import org.opensearch.serverless.repository.SnapshotPaths;
import org.opensearch.serverless.repository.SnapshotRecord;
import org.opensearch.serverless.restcore.RestReplies;
import org.opensearch.serverless.store.CommitManifest;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Runs the snapshot requests {@link SnapshotHandler} parsed: creating a snapshot by capturing each index's published
 * commits, describing, listing and deleting snapshots, and restoring one into new indices.
 */
final class SnapshotOperations {

    private static final org.apache.logging.log4j.Logger LOGGER = org.apache.logging.log4j.LogManager.getLogger(SnapshotOperations.class);

    private final SnapshotHandler handler;

    SnapshotOperations(SnapshotHandler handler) {
        this.handler = handler;
    }

    /**
     * Takes a snapshot: index resolution, manifest gathering, a standard capture's blob copy and the
     * final record write all run inside one gate, under one action name — not just the write at the end.
     * A privilege evaluator that only saw the write would never see a caller who was refused before
     * reaching it, and every composite operation on this surface (update, delete-by-query, restore) makes
     * the same choice for the same reason.
     */
    void handleCreate(
        org.opensearch.rest.RestChannel channel,
        MetadataPlane metadata,
        String repo,
        String snapshot,
        List<String> indexNames,
        boolean ignoreUnavailable,
        boolean partial,
        boolean captureGlobalState,
        boolean waitForCompletion
    ) throws Exception {
        final SnapshotRecord record;
        try {
            if (captureGlobalState) {
                // The state is configuration manage_snapshots cannot write directly, so this is checked on its own, after the
                // body was read and before anything is read or written.
                handler.gated(
                    SnapshotGlobalState.ACTION,
                    new org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest(repo, snapshot),
                    () -> null
                );
            }
            record = handler.gated(
                org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotAction.NAME,
                new org.opensearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest(repo, snapshot),
                // capture() writes the record itself: the provisional one before a manifest is read, and the
                // finished one over it. A second createSnapshot here found its own record and refused.
                () -> capture(metadata, repo, snapshot, indexNames, ignoreUnavailable, partial, captureGlobalState)
            );
        } catch (RepositoryMissingException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.NOT_FOUND, "repository_missing_exception", e.getMessage()));
            return;
        } catch (SnapshotHandler.IndexNotFoundForOperationException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.NOT_FOUND, "index_not_found", e.getMessage()));
            return;
        } catch (SnapshotHandler.SystemIndexException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.FORBIDDEN, "system_index", e.getMessage()));
            return;
        } catch (SnapshotHandler.NothingPublishedException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.CONFLICT, "nothing_published", e.getMessage()));
            return;
        } catch (SnapshotAlreadyExistsException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "snapshot_already_exists", e.getMessage()));
            return;
        } catch (SnapshotGlobalState.ChangedException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.CONFLICT, "snapshot_state_changed", e.getMessage()));
            return;
        } catch (SnapshotGlobalState.TooLargeException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "snapshot_too_large", e.getMessage()));
            return;
        }

        if (waitForCompletion == false) {
            handler.respondAccepted(channel);
            return;
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            builder.startObject();
            builder.startObject("snapshot");
            writeSnapshotInfo(builder, record, false);
            builder.endObject();
            builder.endObject();
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
        }
    }

    /**
     * Resolves every named index's current commit and, for a standard repository, copies it into the
     * repository's own storage. Runs entirely inside {@link #handleCreate}'s gate; everything it throws is
     * caught there, once, after the gate returns.
     *
     * <p><b>The record is written before a manifest is read.</b> First every index is described, then a
     * provisional record naming each one -- uuid, shard count, shape, and no commits -- is written under
     * put-if-absent, and only then are the manifests read and, for a standard repository, the blobs
     * copied. The provisional record is what {@code MetadataPlane#purgeShardData} and the collector consult,
     * so an index deleted during the capture keeps its shard data until the capture has finished with it.
     * Without it a delete landing after the manifests were read and before the record existed purged
     * exactly the blobs a {@code SUCCESS} snapshot then named, and the first restore was the first anyone
     * heard of it. Writing the record first also settles the name before any blob is copied: a duplicate
     * name is refused before it pays for the copy, and never writes into the live snapshot's storage.
     *
     * <p>A capture that fails after the provisional record deletes it, and with it whatever a standard
     * repository had copied so far, so a failed attempt leaves no storage that nothing names.
     */
    SnapshotRecord capture(
        MetadataPlane metadata,
        String repo,
        String snapshot,
        List<String> indexNames,
        boolean ignoreUnavailable,
        boolean partial,
        boolean captureGlobalState
    ) throws Exception {
        final Optional<RepositoryDescriptor> repoDescriptor = metadata.describeRepository(repo);
        if (repoDescriptor.isEmpty()) {
            throw new RepositoryMissingException(repo);
        }
        final boolean shallow = repoDescriptor.get().shallowByDefault();
        final long startTime = metadata.clock().getAsLong();
        final BlobStore blobStore = metadata.blobStore();
        final NodeContext serving = handler.node.get();

        // Every index described first: what the provisional record needs, and where a name is refused
        // before anything has been written.
        final Map<String, IndexDescriptor> described = new LinkedHashMap<>();
        for (String raw : indexNames) {
            final String trimmed = raw.trim();
            if (serving != null && serving.isSystemIndex(trimmed)) {
                // A plugin's own index. Captured and restored under another name, its records -- a
                // credential store's password hashes -- would be readable through the ordinary API, which is
                // exactly what declaring it a system index exists to prevent.
                throw new SnapshotHandler.SystemIndexException(trimmed);
            }
            final Optional<IndexDescriptor> descriptor = metadata.describe(trimmed);
            if (descriptor.isEmpty()) {
                if (ignoreUnavailable) {
                    continue;
                }
                throw new SnapshotHandler.IndexNotFoundForOperationException(trimmed);
            }
            described.put(trimmed, descriptor.get());
        }

        // Read first, before any shard work, so a refusal for size costs no copy and a take that fails leaves nothing behind.
        final Map<String, Object> globalState = captureGlobalState ? SnapshotGlobalState.capture(metadata) : null;
        final boolean keepFailedShards = serving != null && SnapshotSettings.PARTIAL_SHARDS.get(serving.settings());
        final String snapshotUuid = UUIDs.randomBase64UUID();
        final Map<String, SnapshotRecord.SnapshottedIndex> provisional = new LinkedHashMap<>();
        for (Map.Entry<String, IndexDescriptor> index : described.entrySet()) {
            provisional.put(
                index.getKey(),
                new SnapshotRecord.SnapshottedIndex(
                    index.getValue().uuid(),
                    index.getValue().numberOfShards(),
                    index.getValue().mapping(),
                    SnapshotBlobs.settingsOf(index.getValue()),
                    Map.of()
                )
            );
        }
        final SnapshotRecord reservation = metadata.createSnapshot(
            new SnapshotRecord(repo, snapshot, snapshotUuid, shallow, startTime, startTime, provisional)
        );

        try {
            // The provisional pin is visible before verifying the incarnation. An orphan sweep that
            // already observed the index's deletion can therefore neither miss a valid new capture nor
            // delete data a capture started from a stale descriptor is about to read.
            for (Map.Entry<String, IndexDescriptor> index : described.entrySet()) {
                metadata.verifyCaptureIncarnation(index.getKey(), index.getValue().uuid());
            }
            final Map<String, SnapshotRecord.SnapshottedIndex> captured = new LinkedHashMap<>();
            for (Map.Entry<String, IndexDescriptor> index : described.entrySet()) {
                final String trimmed = index.getKey();
                final IndexDescriptor descriptor = index.getValue();
                final Map<Integer, CommitManifest> shards = new LinkedHashMap<>();
                final List<Integer> failed = new ArrayList<>();
                boolean complete = true;
                for (int shard : descriptor.unitIds()) {
                    final Optional<CommitManifest> manifest = metadata.segmentPublisher(trimmed, descriptor.uuid(), shard).readManifest();
                    if (manifest.isEmpty()) {
                        if (partial && keepFailedShards) {
                            failed.add(shard);
                            continue;
                        }
                        if (partial) {
                            complete = false;
                            break;
                        }
                        throw new SnapshotHandler.NothingPublishedException(trimmed, shard);
                    }
                    shards.put(shard, manifest.get());
                }
                if (complete == false) {
                    // partial=true and this index could not be captured in full -- skipped rather than
                    // failing the whole snapshot, the one meaning "partial" has here: less than requested,
                    // never a lie about what was captured.
                    continue;
                }

                final Map<Integer, CommitManifest> stored;
                if (shallow) {
                    stored = shards;
                } else {
                    stored = new LinkedHashMap<>();
                    for (Map.Entry<Integer, CommitManifest> shard : shards.entrySet()) {
                        final BlobPath sourceBase = RegisterMap.shardData(metadata.basePath(), trimmed, descriptor.uuid(), shard.getKey());
                        final BlobPath destBase = SnapshotPaths.snapshotShardData(
                            metadata.basePath(),
                            reservation,
                            trimmed,
                            shard.getKey()
                        );
                        stored.put(shard.getKey(), SnapshotBlobs.copyShardBlobs(blobStore, sourceBase, destBase, shard.getValue()));
                    }
                }
                captured.put(
                    trimmed,
                    new SnapshotRecord.SnapshottedIndex(
                        descriptor.uuid(),
                        descriptor.numberOfShards(),
                        descriptor.mapping(),
                        SnapshotBlobs.settingsOf(descriptor),
                        stored,
                        null,
                        null,
                        failed
                    )
                );
            }
            if (described.isEmpty() == false && captured.values().stream().allMatch(index -> index.shards().isEmpty())) {
                // Nothing was captured anywhere: a record of no commits is not a snapshot of anything.
                throw new SnapshotHandler.NothingPublishedException();
            }

            final long endTime = metadata.clock().getAsLong();
            final SnapshotRecord finished = new SnapshotRecord(
                repo,
                snapshot,
                snapshotUuid,
                shallow,
                startTime,
                endTime,
                withAliases(metadata, serving, described, captured),
                globalState
            ).withStorageGeneration(reservation.storageGeneration());
            SnapshotGlobalState.checkRecordFits(finished);
            metadata.finishSnapshot(finished);
            return finished;
        } catch (Exception e) {
            // The provisional record, and whatever a standard repository had copied so far. The record
            // names no shards yet, so deleting it alone would leave the copies unnamed and unreachable.
            try {
                metadata.deleteSnapshot(reservation);
            } catch (Exception cleanup) {
                e.addSuppressed(cleanup);
            }
            if (shallow == false) {
                try {
                    blobStore.blobContainer(SnapshotPaths.snapshotData(metadata.basePath(), reservation.storageGeneration())).delete();
                } catch (Exception cleanup) {
                    e.addSuppressed(cleanup);
                }
            }
            throw e;
        }
    }

    /**
     * The captured indices, each with the aliases that named it when {@link SnapshotSettings#CAPTURE_ALIASES} is on; the
     * same map, untouched and with no register read, when it is off.
     */
    private static Map<String, SnapshotRecord.SnapshottedIndex> withAliases(
        MetadataPlane metadata,
        NodeContext serving,
        Map<String, IndexDescriptor> described,
        Map<String, SnapshotRecord.SnapshottedIndex> captured
    ) throws IOException {
        if (serving == null || captured.isEmpty() || SnapshotSettings.CAPTURE_ALIASES.get(serving.settings()) == false) {
            return captured;
        }
        final Map<String, IndexDescriptor> read = new LinkedHashMap<>();
        for (String name : captured.keySet()) {
            read.put(name, described.get(name));
        }
        final Map<String, SnapshotAliasCapture.Captured> found = SnapshotAliasCapture.capture(
            metadata,
            serving.threadPool().executor(org.opensearch.threadpool.ThreadPool.Names.GENERIC),
            read
        );
        final Map<String, SnapshotRecord.SnapshottedIndex> withAliases = new LinkedHashMap<>();
        for (Map.Entry<String, SnapshotRecord.SnapshottedIndex> index : captured.entrySet()) {
            final SnapshotAliasCapture.Captured aliases = found.get(index.getKey());
            final SnapshotRecord.SnapshottedIndex was = index.getValue();
            withAliases.put(
                index.getKey(),
                aliases == null ? was : was.withAliases(aliases.aliases(), aliases.truncated() ? Boolean.TRUE : null)
            );
        }
        return withAliases;
    }

    void handleDescribe(org.opensearch.rest.RestChannel channel, MetadataPlane metadata, String repo, String snapshot) throws Exception {
        final Optional<SnapshotRecord> record = handler.gated(
            org.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsAction.NAME,
            new org.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsRequest(repo, new String[] { snapshot }),
            () -> metadata.snapshot(repo, snapshot)
        );
        if (record.isEmpty()) {
            channel.sendResponse(
                RestReplies.error(channel, RestStatus.NOT_FOUND, "snapshot_missing_exception", "no such snapshot: " + repo + "/" + snapshot)
            );
            return;
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            builder.startObject();
            builder.startArray("snapshots");
            builder.startObject();
            writeSnapshotInfo(builder, record.get(), true);
            builder.endObject();
            builder.endArray();
            builder.endObject();
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
        }
    }

    /**
     * @param only the snapshot names to include, or null for every snapshot in the repository
     */
    void handleList(org.opensearch.rest.RestChannel channel, MetadataPlane metadata, String repo, List<String> only) throws Exception {
        final List<SnapshotRecord> records = handler.gated(
            org.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsAction.NAME,
            new org.opensearch.action.admin.cluster.snapshots.get.GetSnapshotsRequest(repo),
            () -> metadata.describeRepository(repo).isEmpty() ? null : metadata.listSnapshots(repo)
        );
        if (records == null) {
            // Core's answer for a repository that is not registered, rather than an empty list that reads
            // as "registered and holding nothing".
            channel.sendResponse(
                RestReplies.error(channel, RestStatus.NOT_FOUND, "repository_missing_exception", "[" + repo + "] missing")
            );
            return;
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            builder.startObject();
            builder.startArray("snapshots");
            for (SnapshotRecord record : records) {
                if (only != null && only.contains(record.name()) == false) {
                    continue;
                }
                builder.startObject();
                writeSnapshotInfo(builder, record, false);
                builder.endObject();
            }
            builder.endArray();
            builder.endObject();
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
        }
    }

    void handleDelete(org.opensearch.rest.RestChannel channel, MetadataPlane metadata, String repo, List<String> names) throws Exception {
        for (String name : names) {
            final boolean existed = handler.gated(
                org.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotAction.NAME,
                new org.opensearch.action.admin.cluster.snapshots.delete.DeleteSnapshotRequest(repo, name),
                () -> metadata.deleteSnapshot(repo, name)
            );
            if (existed == false) {
                channel.sendResponse(
                    RestReplies.error(channel, RestStatus.NOT_FOUND, "snapshot_missing_exception", "no such snapshot: " + repo + "/" + name)
                );
                return;
            }
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            builder.startObject();
            builder.field("acknowledged", true);
            builder.endObject();
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
        }
    }

    @SuppressWarnings("unchecked")
    /**
     * Restores a snapshot: reading the record, resolving and validating every target name, and the whole
     * copy all run inside one gate, under {@code RestoreSnapshotAction}'s name — including the snapshot
     * lookup itself, so a restore attempt against a snapshot that turns out not to exist is still an
     * attempt a privilege evaluator sees, the same choice {@link #handleCreate} makes for the same reason.
     */
    void handleRestore(
        org.opensearch.rest.RestChannel channel,
        MetadataPlane metadata,
        String repo,
        String snapshot,
        Map<String, Object> body,
        boolean waitForCompletion
    ) throws Exception {
        final RestoreOutcome outcome;
        final NodeContext node = handler.node.get();
        final BackgroundRestores restores = node == null ? null : node.part(BackgroundRestores.class);
        final BackgroundRestores background = waitForCompletion == false && restores != null && restores.enabled() ? restores : null;
        try {
            if (SnapshotRequestBodies.readBoolean(body.get("include_global_state"), false)) {
                // Checked on its own after the body was read and before anything is read or written: the state is configuration
                // the snapshot actions cannot write directly.
                handler.gated(
                    SnapshotGlobalState.ACTION,
                    new org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest(repo, snapshot),
                    () -> null
                );
            }
            outcome = handler.gated(
                org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotAction.NAME,
                new org.opensearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest(repo, snapshot),
                () -> restore(metadata, repo, snapshot, body, background)
            );
        } catch (BackgroundRestores.TooManyRestores e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.TOO_MANY_REQUESTS, "too_many_restores", e.getMessage()));
            return;
        } catch (BackgroundRestores.NotStarted e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "restore_not_started", e.getMessage()));
            return;
        } catch (BackgroundRestores.Draining e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.SERVICE_UNAVAILABLE, "node_stopping", e.getMessage()));
            return;
        } catch (SnapshotHandler.SnapshotMissingException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.NOT_FOUND, "snapshot_missing_exception", e.getMessage()));
            return;
        } catch (SnapshotHandler.IndexNotCapturedException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.NOT_FOUND, "index_not_found", e.getMessage()));
            return;
        } catch (SnapshotHandler.IndexNameCollisionException | IndexAlreadyExistsException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "index_already_exists", e.getMessage()));
            return;
        } catch (SnapshotHandler.SystemIndexException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.FORBIDDEN, "system_index", e.getMessage()));
            return;
        } catch (SnapshotHandler.SnapshotInProgressException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.CONFLICT, "snapshot_in_progress", e.getMessage()));
            return;
        } catch (SnapshotHandler.PartialSnapshotRestoreException e) {
            channel.sendResponse(
                RestReplies.error(channel, RestStatus.INTERNAL_SERVER_ERROR, "snapshot_restore_exception", e.getMessage())
            );
            return;
        } catch (SnapshotHandler.InvalidAliasNameException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "invalid_alias_name_exception", e.getMessage()));
            return;
        } catch (SnapshotHandler.TooManyAliasesException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "illegal_argument_exception", e.getMessage()));
            return;
        } catch (SnapshotHandler.SnapshotUnreadableException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.INTERNAL_SERVER_ERROR, "snapshot_unreadable", e.getMessage()));
            return;
        } catch (SnapshotGlobalState.BoundException e) {
            channel.sendResponse(RestReplies.error(channel, RestStatus.BAD_REQUEST, "illegal_argument_exception", e.getMessage()));
            return;
        } catch (SnapshotHandler.RestoreConflictException e) {
            // Reported, not counted as a success. The manifest compare-and-swap result used to be
            // discarded, so a shard that a writer had already published on the fresh index stayed empty
            // behind {"failed": 0}, with the copied blobs unreferenced in the live term.
            channel.sendResponse(RestReplies.error(channel, RestStatus.CONFLICT, "restore_conflict", e.getMessage()));
            return;
        }

        if (waitForCompletion == false) {
            handler.respondAccepted(channel);
            return;
        }
        try (XContentBuilder builder = channel.newBuilder()) {
            builder.startObject();
            builder.startObject("snapshot");
            builder.field("snapshot", snapshot);
            builder.field("indices", outcome.targets().values());
            builder.startObject("shards");
            builder.field("total", outcome.totalShards());
            builder.field("failed", outcome.failedShards());
            builder.field("successful", outcome.totalShards() - outcome.failedShards());
            builder.endObject();
            if (outcome.aliasesRestored() != null) {
                builder.field("aliases_restored", outcome.aliasesRestored());
                if (outcome.failedAliases().isEmpty() == false) {
                    builder.field("failed_aliases", outcome.failedAliases());
                }
                if (outcome.truncatedIndices().isEmpty() == false) {
                    builder.field("aliases_truncated", outcome.truncatedIndices());
                }
            }
            if (outcome.globalStateRestored() != null) {
                builder.field("global_state_restored", outcome.globalStateRestored());
                if (outcome.failedGlobalState().isEmpty() == false) {
                    builder.field("failed_global_state", outcome.failedGlobalState());
                }
            }
            builder.endObject();
            builder.endObject();
            channel.sendResponse(new BytesRestResponse(RestStatus.OK, builder));
        }
    }

    /**
     * What one restore did: every source index's target name, how many shards it copied, and, when it was asked for
     * aliases, how many it added, which it could not, and which restored indices had more aliases than the snapshot named.
     */
    record RestoreOutcome(Map<String, String> targets, int totalShards, int failedShards, Integer aliasesRestored, List<
        String> failedAliases, List<String> truncatedIndices, Integer globalStateRestored, List<String> failedGlobalState) {
    }

    /**
     * Resolves the snapshot, validates every target name (no rename collision, no existing index in the
     * way), then creates and populates each restored index. Runs entirely inside {@link #handleRestore}'s
     * gate; everything it throws is caught there, once, after the gate returns.
     */
    RestoreOutcome restore(MetadataPlane metadata, String repo, String snapshot, Map<String, Object> body) throws Exception {
        return restore(metadata, repo, snapshot, body, null);
    }

    /**
     * Restores a snapshot, in the background when {@code background} is given: every check, and each restored index's
     * descriptor, marked, before this returns; the copy, the unmark, the aliases and the global state on a generic thread.
     */
    RestoreOutcome restore(MetadataPlane metadata, String repo, String snapshot, Map<String, Object> body, BackgroundRestores background)
        throws Exception {
        final Optional<SnapshotRecord> found = metadata.snapshot(repo, snapshot);
        if (found.isEmpty()) {
            throw new SnapshotHandler.SnapshotMissingException(repo, snapshot);
        }
        final SnapshotRecord record = found.get();
        if (SnapshotRecord.inProgress(record)) {
            throw new SnapshotHandler.SnapshotInProgressException(repo, snapshot);
        }
        final NodeContext serving = handler.node.get();

        final List<String> requested = body.containsKey("indices")
            ? SnapshotRequestBodies.readIndices(body.get("indices"))
            : List.copyOf(record.indices().keySet());
        for (String name : requested) {
            if (record.indices().containsKey(name) == false) {
                throw new SnapshotHandler.IndexNotCapturedException(name);
            }
        }

        final boolean partialRestore = SnapshotRequestBodies.readBoolean(body.get("partial"), false);
        int failedShards = 0;
        for (String name : requested) {
            final List<Integer> failed = record.indices().get(name).failedShards();
            if (failed.isEmpty() == false && partialRestore == false) {
                throw new SnapshotHandler.PartialSnapshotRestoreException(name, failed);
            }
            failedShards += failed.size();
        }

        final Object patternField = body.get("rename_pattern");
        final Object replacementField = body.get("rename_replacement");
        final boolean rename = patternField != null && replacementField != null;
        final Pattern pattern = rename ? Pattern.compile(String.valueOf(patternField)) : null;
        final String replacement = rename ? String.valueOf(replacementField) : null;

        // Every target name resolved and validated before anything is restored -- matching real
        // OpenSearch, which refuses the whole restore rather than half of it if a target collides.
        final Map<String, String> targets = new LinkedHashMap<>();
        final Map<String, String> byTarget = new LinkedHashMap<>();
        for (String original : requested) {
            final String target = rename ? pattern.matcher(original).replaceAll(replacement) : original;
            final String collidingSource = byTarget.put(target, original);
            if (collidingSource != null) {
                throw new SnapshotHandler.IndexNameCollisionException(collidingSource, original, target);
            }
            if (serving != null && (serving.isSystemIndex(original) || serving.isSystemIndex(target))) {
                // Neither a captured system index nor a target under a system-index pattern: the first is
                // a plugin's records restored somewhere readable, the second a name minted under a pattern
                // the plugin owns, on a path PUT /{index}'s guard never sees.
                throw new SnapshotHandler.SystemIndexException(serving.isSystemIndex(original) ? original : target);
            }
            if (metadata.describe(target).isPresent()) {
                throw new IndexAlreadyExistsException(target);
            }
            targets.put(original, target);
        }

        // Read strictly before the first write: a malformed state refuses the restore rather than half of it.
        SnapshotGlobalState.Parsed globalState = null;
        if (SnapshotRequestBodies.readBoolean(body.get("include_global_state"), false)) {
            try {
                globalState = SnapshotGlobalState.read(record.globalState());
            } catch (IOException unreadable) {
                throw SnapshotHandler.SnapshotUnreadableException.ofGlobalState(repo, snapshot, unreadable.getMessage());
            }
            SnapshotGlobalState.checkBounds(metadata, globalState);
        }

        final boolean includeAliases = SnapshotRequestBodies.readBoolean(body.get("include_aliases"), false);
        SnapshotAliasRestore.Plan aliasPlan = null;
        Map<String, org.opensearch.serverless.metadata.DescriptorResolution> aliasesBefore = Map.of();
        if (includeAliases) {
            final Object aliasPattern = body.get("rename_alias_pattern");
            final Object aliasReplacement = body.get("rename_alias_replacement");
            final boolean renameAliases = aliasPattern != null && aliasReplacement != null;
            try {
                aliasPlan = SnapshotAliasRestore.plan(
                    record,
                    targets,
                    renameAliases ? Pattern.compile(String.valueOf(aliasPattern)) : null,
                    renameAliases ? String.valueOf(aliasReplacement) : null
                );
            } catch (IOException unreadable) {
                throw new SnapshotHandler.SnapshotUnreadableException(repo, snapshot, unreadable.getMessage());
            }
            aliasesBefore = SnapshotAliasRestore.resolve(metadata, aliasPlan.byAlias());
            if (aliasPlan.truncated().isEmpty() == false) {
                LOGGER.info("restoring [{}/{}] with aliases of {} cut by the take", repo, snapshot, aliasPlan.truncated());
            }
        }

        if (background != null) {
            return startInBackground(metadata, serving, record, targets, failedShards, aliasPlan, aliasesBefore, globalState, background);
        }
        // Every target created so far, so a restore that fails part-way removes what it made rather than
        // leaving earlier targets restored and the current one with nothing published behind its name.
        final Map<String, String> created = new LinkedHashMap<>();
        int shardsRestored = 0;
        try {
            for (Map.Entry<String, String> restoring : targets.entrySet()) {
                final SnapshotRecord.SnapshottedIndex capturedIndex = record.indices().get(restoring.getKey());
                final IndexDescriptor restoredDescriptor = RestoreCopy.targetDescriptor(
                    metadata,
                    capturedIndex,
                    restoring.getValue(),
                    false
                );
                metadata.createIndex(restoredDescriptor);
                created.put(restoring.getValue(), restoredDescriptor.uuid());
                shardsRestored += RestoreCopy.copyIndex(metadata, record, restoring.getKey(), restoredDescriptor, () -> {});
            }
        } catch (Exception e) {
            RestoreCopy.deleteCreated(metadata, created, e);
            throw e;
        }
        final Finished finished = finish(metadata, serving, aliasPlan, aliasesBefore, globalState);
        return new RestoreOutcome(
            targets,
            shardsRestored + failedShards,
            failedShards,
            finished.aliasesRestored(),
            finished.failedAliases(),
            finished.truncated(),
            finished.stateRestored(),
            finished.failedState()
        );
    }

    /**
     * Takes a slot, creates every restored index marked, so a search or a write is refused 503 rather than seeing a part, and
     * hands the copy to a generic thread. A name that appears between the check and the create refuses the restore and the
     * indices created before it are deleted; the slot is given back on every refusal.
     */
    private RestoreOutcome startInBackground(
        MetadataPlane metadata,
        NodeContext serving,
        SnapshotRecord record,
        Map<String, String> targets,
        int failedShards,
        SnapshotAliasRestore.Plan aliasPlan,
        Map<String, org.opensearch.serverless.metadata.DescriptorResolution> aliasesBefore,
        SnapshotGlobalState.Parsed globalState,
        BackgroundRestores background
    ) throws Exception {
        background.take();
        final Map<String, String> created = new LinkedHashMap<>();
        final Map<String, IndexDescriptor> descriptors = new LinkedHashMap<>();
        boolean handedOff = false;
        try {
            for (Map.Entry<String, String> restoring : targets.entrySet()) {
                final IndexDescriptor marked = RestoreCopy.targetDescriptor(
                    metadata,
                    record.indices().get(restoring.getKey()),
                    restoring.getValue(),
                    true
                );
                metadata.createIndex(marked);
                created.put(restoring.getValue(), marked.uuid());
                descriptors.put(restoring.getKey(), marked);
            }
            try {
                serving.threadPool()
                    .executor(org.opensearch.threadpool.ThreadPool.Names.GENERIC)
                    .execute(
                        () -> copyInBackground(
                            metadata,
                            serving,
                            record,
                            descriptors,
                            created,
                            aliasPlan,
                            aliasesBefore,
                            globalState,
                            background
                        )
                    );
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                throw new BackgroundRestores.NotStarted(rejected);
            }
            handedOff = true;
        } catch (Exception | Error e) {
            RestoreCopy.deleteCreated(metadata, created, e);
            throw e;
        } finally {
            if (handedOff == false) {
                background.release(true);
            }
        }
        int total = failedShards;
        for (IndexDescriptor descriptor : descriptors.values()) {
            total += descriptor.numberOfShards();
        }
        return new RestoreOutcome(targets, total, failedShards, null, List.of(), List.of(), null, List.of());
    }

    private void copyInBackground(
        MetadataPlane metadata,
        NodeContext serving,
        SnapshotRecord record,
        Map<String, IndexDescriptor> descriptors,
        Map<String, String> created,
        SnapshotAliasRestore.Plan aliasPlan,
        Map<String, org.opensearch.serverless.metadata.DescriptorResolution> aliasesBefore,
        SnapshotGlobalState.Parsed globalState,
        BackgroundRestores background
    ) {
        boolean succeeded = false;
        // The indices still marked: a failure deletes only these. Once an index is unmarked it serves searches and takes
        // writes, and nothing after that point removes it, as in a synchronous restore.
        final Map<String, String> marked = new LinkedHashMap<>(created);
        try {
            background.runBeforeCopy();
            final org.opensearch.common.CheckedRunnable<java.io.IOException> stopIfDraining = () -> {
                if (background.draining() || Thread.currentThread().isInterrupted()) {
                    throw new java.io.InterruptedIOException("the node is stopping; the restore stopped between files");
                }
            };
            for (Map.Entry<String, IndexDescriptor> restoring : descriptors.entrySet()) {
                RestoreCopy.copyIndex(metadata, record, restoring.getKey(), restoring.getValue(), stopIfDraining);
            }
            for (IndexDescriptor index : descriptors.values()) {
                RestoreCopy.unmark(metadata, index);
                marked.remove(index.name());
            }
            succeeded = true;
        } catch (Exception | Error e) {
            // Cleared so the deletes below are not refused by an interrupt the node's stop delivered; set again after.
            final boolean interrupted = Thread.interrupted();
            RestoreCopy.deleteCreated(metadata, marked, e);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            LOGGER.warn(
                () -> new org.apache.logging.log4j.message.ParameterizedMessage(
                    "background restore of [{}/{}] failed; the indices it left marked {} were deleted",
                    record.repo(),
                    record.name(),
                    marked.keySet()
                ),
                e
            );
            if (e instanceof VirtualMachineError fatal) {
                background.release(false);
                throw fatal;
            }
        }
        if (succeeded) {
            try {
                final Finished finished = finish(metadata, serving, aliasPlan, aliasesBefore, globalState);
                if (finished.failedAliases().isEmpty() == false || finished.failedState().isEmpty() == false) {
                    LOGGER.warn(
                        "background restore of [{}/{}] could not add aliases {} or global state {}",
                        record.repo(),
                        record.name(),
                        finished.failedAliases(),
                        finished.failedState()
                    );
                }
            } catch (Exception e) {
                succeeded = false;
                LOGGER.warn(
                    () -> new org.apache.logging.log4j.message.ParameterizedMessage(
                        "background restore of [{}/{}] restored its indices but could not apply its aliases or global state",
                        record.repo(),
                        record.name()
                    ),
                    e
                );
            }
        }
        background.release(succeeded);
    }

    /** What the aliases and the global state of a restore added, and what they could not. */
    private record Finished(Integer aliasesRestored, List<String> failedAliases, List<String> truncated, Integer stateRestored, List<
        String> failedState) {
    }

    /** Adds the aliases and the global state after every index is whole: nothing applied here ever removes an index. */
    private Finished finish(
        MetadataPlane metadata,
        NodeContext serving,
        SnapshotAliasRestore.Plan aliasPlan,
        Map<String, org.opensearch.serverless.metadata.DescriptorResolution> aliasesBefore,
        SnapshotGlobalState.Parsed globalState
    ) throws Exception {
        Integer aliasesRestored = null;
        List<String> failedAliases = List.of();
        List<String> truncated = List.of();
        if (aliasPlan != null) {
            failedAliases = SnapshotAliasRestore.apply(metadata, aliasPlan.byAlias(), aliasesBefore);
            aliasesRestored = aliasPlan.byAlias().size() - failedAliases.size();
            truncated = aliasPlan.truncated();
        }
        Integer stateRestored = null;
        List<String> failedState = List.of();
        if (globalState != null) {
            final SnapshotGlobalState.Restored restored = SnapshotGlobalState.restore(metadata, serving, handler.checks, globalState);
            stateRestored = restored.applied();
            failedState = restored.failed();
        }
        return new Finished(aliasesRestored, failedAliases, truncated, stateRestored, failedState);
    }

    /** The most failure entries one snapshot answer lists; the failed count stays exact. */
    static final int MAX_FAILURES = 1000;

    void writeSnapshotInfo(XContentBuilder builder, SnapshotRecord record, boolean withFailures) throws IOException {
        builder.field("snapshot", record.name());
        builder.field("uuid", record.uuid());
        builder.field("version_id", Version.CURRENT.id);
        builder.field("version", Version.CURRENT.toString());
        builder.field("remote_store_index_shallow_copy", record.shallow());
        builder.field("indices", record.indices().keySet());
        builder.startArray("data_streams").endArray();
        // True only when the take captured it: a snapshot that asked and was not given the state says false.
        builder.field("include_global_state", record.globalState() != null);
        // A record whose indices have no commits yet is a capture still running -- see
        // SnapshotRecord.capturing -- and says so rather than reporting a success with no shards.
        builder.field("state", SnapshotRecord.inProgress(record) ? "IN_PROGRESS" : SnapshotRecord.partial(record) ? "PARTIAL" : "SUCCESS");
        builder.field("start_time", Instant.ofEpochMilli(record.startTimeMillis()).toString());
        builder.field("start_time_in_millis", record.startTimeMillis());
        builder.field("end_time", Instant.ofEpochMilli(record.endTimeMillis()).toString());
        builder.field("end_time_in_millis", record.endTimeMillis());
        builder.field("duration_in_millis", record.endTimeMillis() - record.startTimeMillis());
        int captured = 0;
        int failed = 0;
        builder.startArray("failures");
        for (Map.Entry<String, SnapshotRecord.SnapshottedIndex> index : record.indices().entrySet()) {
            captured += index.getValue().shards().size();
            for (int shard : index.getValue().failedShards()) {
                if (withFailures && failed < MAX_FAILURES) {
                    builder.startObject();
                    builder.field("index", index.getKey());
                    builder.field("index_uuid", index.getValue().uuid());
                    builder.field("shard_id", shard);
                    builder.field("reason", "no commit was published when the snapshot was taken");
                    builder.field("status", "INTERNAL_SERVER_ERROR");
                    builder.endObject();
                }
                failed++;
            }
        }
        builder.endArray();
        builder.startObject("shards");
        builder.field("total", captured + failed);
        builder.field("failed", failed);
        builder.field("successful", captured);
        builder.endObject();
    }
}
