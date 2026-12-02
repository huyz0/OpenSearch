/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.membership;

import org.opensearch.common.blobstore.BlobRegister;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.TreeSet;

/** The members index's bytes: one node id a line, sorted. */
final class MemberIds {

    private MemberIds() {}

    /**
     * Encodes node ids.
     *
     * @param ids the ids
     * @return the index's bytes
     */
    static BytesReference encode(Set<String> ids) {
        return new BytesArray(String.join("\n", new TreeSet<>(ids)).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Decodes the ids an index register holds, skipping blank lines.
     *
     * @param register the members index
     * @return the ids, in their stored order
     */
    static Set<String> decode(BlobRegister register) {
        final Set<String> ids = new LinkedHashSet<>();
        for (String line : register.value().utf8ToString().split("\n")) {
            if (line.isBlank() == false) {
                ids.add(line.trim());
            }
        }
        return ids;
    }

    /**
     * Takes claimed dead leases off the index and, where the store deletes conditionally, deletes them.
     *
     * <p>The index was read BEFORE the leases were claimed. A renewal that loses to a claim must swap the index even if
     * already listed. If it swaps first this stale index swap fails; if this swaps first it adds itself back. Unchanged
     * renewals pay no extra index I/O.
     *
     * @param container the members' container
     * @param index the index as the refresh read it
     * @param prunable each claimed lease and the generation its claim left
     * @param delete whether the store deletes conditionally
     * @throws java.io.IOException if the index cannot be swapped
     */
    static void prune(
        org.opensearch.common.blobstore.ConditionalBlobContainer container,
        BlobRegister index,
        java.util.Map<String, Long> prunable,
        boolean delete
    ) throws java.io.IOException {
        final Set<String> remaining = decode(index);
        remaining.removeAll(prunable.keySet());
        if (container.compareAndSwapRegister(BlobLeaseMembership.MEMBERS, index.generation(), encode(remaining)).applied() && delete) {
            for (var entry : prunable.entrySet()) {
                try {
                    container.deleteRegisterIfUnchanged(BlobLeaseMembership.LEASE_PREFIX + entry.getKey(), entry.getValue());
                } catch (java.io.IOException e) {
                    // Already unlisted. A retained expired lease costs storage, never recurring reads.
                }
            }
        }
    }

    /**
     * Lists the node ids that have a lease: the members index's fallback, before there is one.
     *
     * @param container the members' container
     * @return the ids
     * @throws java.io.IOException if the listing fails
     */
    static Set<String> listed(org.opensearch.common.blobstore.BlobContainer container) throws java.io.IOException {
        final Set<String> ids = new LinkedHashSet<>();
        // LIST: only while no members index exists yet; the refresh that lists writes one.
        for (String blobName : container.listBlobsByPrefix(BlobLeaseMembership.LEASE_PREFIX).keySet()) {
            ids.add(blobName.substring(BlobLeaseMembership.LEASE_PREFIX.length()));
        }
        return ids;
    }
}
