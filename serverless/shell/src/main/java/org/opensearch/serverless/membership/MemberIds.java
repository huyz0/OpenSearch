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
}
