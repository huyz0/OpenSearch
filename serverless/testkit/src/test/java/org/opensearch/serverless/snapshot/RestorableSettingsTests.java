/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.snapshot;

import org.opensearch.serverless.cluster.IndexDescriptor;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

/** What of a captured index's settings a restore keeps. */
public class RestorableSettingsTests extends OpenSearchTestCase {

    public void testARestoreMarkCapturedMidCopyIsNotRestored() {
        final var restored = SnapshotBlobs.restorableSettings(
            Map.of(IndexDescriptor.RESTORE_IN_PROGRESS_SETTING, "true", "index.refresh_interval", "5s")
        );
        assertFalse(restored.toString(), restored.hasValue(IndexDescriptor.RESTORE_IN_PROGRESS_SETTING));
        assertEquals("5s", restored.get("index.refresh_interval"));
    }
}
