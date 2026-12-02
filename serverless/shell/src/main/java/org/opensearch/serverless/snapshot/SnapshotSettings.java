/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.snapshot;

import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.serverless.settings.SettingsProvider;

import java.util.List;

/** Node settings of the snapshot take. */
public final class SnapshotSettings implements SettingsProvider {

    /** Used by {@link java.util.ServiceLoader}. */
    public SnapshotSettings() {}

    /**
     * Whether a take records the aliases that name each index it captures, so a restore can bring them back. Off, a take
     * writes the record it always wrote and reads no alias register. It stays off until every node that restores the
     * repository's snapshots reads the alias fields: a node that does not ignores them and loses the aliases silently.
     */
    public static final Setting<Boolean> CAPTURE_ALIASES = Setting.boolSetting(
        "serverless.snapshots.take.capture_aliases",
        false,
        Property.NodeScope
    );

    /**
     * Whether a take with {@code partial=true} keeps an index whose shard published no commit, recording the shards without
     * one, instead of leaving the index out. Off, {@code partial=true} keeps its old meaning. A record with failed shards
     * cannot be read safely by a node without the matching reader, so this is turned on only when every node reading the
     * repository has it.
     */
    public static final Setting<Boolean> PARTIAL_SHARDS = Setting.boolSetting(
        "serverless.snapshots.take.partial_shards",
        false,
        Property.NodeScope
    );

    /**
     * Whether a take that asks for {@code include_global_state} embeds the persistent settings, templates, pipelines and
     * stored scripts in the record. Off, a take writes the record it always wrote and reads none of them. It stays off until
     * every node that restores or rewrites the repository's snapshots carries the member through: a node that does not
     * drops it silently on its next rewrite.
     */
    public static final Setting<Boolean> CAPTURE_GLOBAL_STATE = Setting.boolSetting(
        "serverless.snapshots.take.capture_global_state",
        false,
        Property.NodeScope
    );

    /**
     * Whether a restore with {@code wait_for_completion} absent or false answers {@code {"accepted":true}} once every check
     * before the first write has passed and each restored index exists, marked, and copies on a background thread. Off, every
     * restore copies before it answers, as before. On, a failure in the copy is no longer the caller's answer: the restored
     * indices are deleted and the failure is logged, and a node stopped mid-copy leaves the marked index to be deleted.
     */
    public static final Setting<Boolean> RESTORE_BACKGROUND = Setting.boolSetting(
        "serverless.snapshots.restore.background.enabled",
        false,
        Property.NodeScope
    );

    /** The most background restores one node runs at once; one more is refused with a 429. */
    public static final Setting<Integer> RESTORE_BACKGROUND_MAX = Setting.intSetting(
        "serverless.snapshots.restore.background.max",
        2,
        1,
        16,
        Property.NodeScope
    );

    /** How long a node stopping waits for its background restores to stop between shards and remove what they made. */
    public static final Setting<org.opensearch.common.unit.TimeValue> RESTORE_BACKGROUND_GRACE = Setting.timeSetting(
        "serverless.snapshots.restore.background.grace",
        org.opensearch.common.unit.TimeValue.timeValueSeconds(30),
        org.opensearch.common.unit.TimeValue.ZERO,
        Property.NodeScope
    );

    @Override
    public List<Setting<?>> settings() {
        return List.of(
            CAPTURE_ALIASES,
            PARTIAL_SHARDS,
            CAPTURE_GLOBAL_STATE,
            RESTORE_BACKGROUND,
            RESTORE_BACKGROUND_MAX,
            RESTORE_BACKGROUND_GRACE
        );
    }
}
