/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.testkit;

import org.opensearch.common.blobstore.BlobPath;
import org.opensearch.common.blobstore.fs.FsBlobStore;
import org.opensearch.serverless.metadata.MetadataPlane;
import org.opensearch.serverless.node.TransportSecretCache;
import org.opensearch.test.OpenSearchTestCase;

import java.util.concurrent.atomic.AtomicLong;

public class TransportSecretCacheTests extends OpenSearchTestCase {

    /**
     * A receiver accepts the previous secret generation for one forward window (at most 30 s), so a sender must read a
     * rotation within that window, not within a lease: with a 60 s lease it reads again after 30 s.
     */
    public void testARotationIsReadWithinTheForwardWindowNotTheLease() throws Exception {
        try (FsBlobStore store = new FsBlobStore(8192, createTempDir(), false)) {
            final AtomicLong now = new AtomicLong(1_000_000L);
            final MetadataPlane plane = new MetadataPlane(store, BlobPath.cleanPath(), now::get, 60_000L);
            final TransportSecretCache cache = new TransportSecretCache(() -> plane);
            final long before = cache.transportSecrets(false).generation();

            final MetadataPlane other = new MetadataPlane(store, BlobPath.cleanPath(), now::get, 60_000L);
            final long rotated = other.rotateTransportSecret().generation();
            assertNotEquals(before, rotated);

            now.addAndGet(29_000L);
            assertEquals("within the window the cached copy is used", before, cache.transportSecrets(false).generation());
            now.addAndGet(2_000L);
            assertEquals(
                "past the 30 s window, before the 60 s lease, it is read again",
                rotated,
                cache.transportSecrets(false).generation()
            );
        }
    }
}
