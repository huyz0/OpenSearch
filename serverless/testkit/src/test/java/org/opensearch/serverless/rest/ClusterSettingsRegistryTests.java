/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.rest;

import org.opensearch.common.settings.Setting;
import org.opensearch.serverless.settings.ServerlessSettings;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;

/** The keys the cluster register serves, against the settings registry. */
public class ClusterSettingsRegistryTests extends OpenSearchTestCase {

    public void testEveryServedSettingIsDefinedAndPassesTheRegistryCheck() {
        for (Setting<?> served : ClusterSettingsHandler.SERVED) {
            assertTrue(served.getKey(), ServerlessSettings.all().contains(served));
            assertRegistryAccepts(served.getKey());
        }
    }

    public void testKeysRustNodesReadAreKeptAndAreNotJavaClusterSettings() {
        for (String key : org.opensearch.serverless.node.NodeSettings.READ_BY_RUST_NODES) {
            assertTrue(key, key.startsWith(ServerlessSettings.NODE_PREFIX));
            assertTrue(key, ClusterSettingsHandler.SERVED.stream().noneMatch(s -> s.match(key)));
            assertRegistryAccepts(key);
        }
    }

    public void testAnUnknownKeyNestedOrNotIsRefusedAndAnIndexKeyCanBeRemoved() {
        final var unknown = expectThrows(
            org.opensearch.OpenSearchStatusException.class,
            () -> ClusterSettingsHandler.admit(null, Map.of("serverless.janitor.dryrun", "true"))
        );
        assertTrue(unknown.getMessage(), unknown.getMessage().contains("unknown setting [serverless.janitor.dryrun]"));
        final java.util.Map<String, Object> removal = new java.util.HashMap<>();
        removal.put("index.serverless.bucket", null);
        ClusterSettingsHandler.admit(null, removal);
    }

    /** The registry check passes the key; a value check of its own may still refuse the empty value used here. */
    private static void assertRegistryAccepts(String key) {
        try {
            ClusterSettingsHandler.admit(null, Map.of(key, "1"));
        } catch (RuntimeException e) {
            assertFalse(key + ": " + e.getMessage(), e.getMessage().contains("unknown setting"));
            assertFalse(key + ": " + e.getMessage(), e.getMessage().contains("not dynamically updateable"));
        }
    }
}
