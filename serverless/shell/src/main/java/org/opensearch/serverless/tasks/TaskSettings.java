/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.serverless.settings.SettingsProvider;

import java.util.List;

/** Node settings of background tasks. */
public final class TaskSettings implements SettingsProvider {

    /** Used by {@link java.util.ServiceLoader}. */
    public TaskSettings() {}

    /**
     * Whether {@code wait_for_completion=false} runs an operation as a background task and the {@code _tasks} API serves it.
     * Off, both are refused with a 501 as before. A task's answer lives in its node's memory and is lost when the node stops,
     * and each running task holds a thread for its whole walk, so this stays off until that trade is measured.
     */
    public static final Setting<Boolean> BACKGROUND = Setting.boolSetting("serverless.tasks.background.enabled", false, Property.NodeScope);

    /**
     * The longest {@code GET /_tasks/{id}?wait_for_completion=true} waits, whatever {@code timeout} it asks for; past it the
     * caller gets core's 504 and asks again. Each waiter holds one of a node's few waiting slots, so the slots turn over.
     */
    public static final Setting<org.opensearch.common.unit.TimeValue> WAIT_MAX = Setting.timeSetting(
        "serverless.tasks.wait.max",
        org.opensearch.common.unit.TimeValue.timeValueMinutes(5),
        org.opensearch.common.unit.TimeValue.timeValueMillis(1),
        Property.NodeScope
    );

    @Override
    public List<Setting<?>> settings() {
        return List.of(BACKGROUND, WAIT_MAX);
    }
}
