/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.ops;

import org.opensearch.common.document.DocumentField;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.collapse.CollapseBuilder;
import org.opensearch.test.OpenSearchTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** The merge keeps the first hit of each collapse value across shards, and hits without one as one group. */
public class SearchMergeCollapseTests extends OpenSearchTestCase {

    private static SearchHit hit(String id, Object value) {
        final Map<String, DocumentField> fields = value == null ? Map.of() : Map.of("user", new DocumentField("user", List.of(value)));
        return new SearchHit(0, id, fields, Map.of());
    }

    private static List<String> ids(List<SearchHit> hits) {
        return hits.stream().map(SearchHit::getId).toList();
    }

    public void testTheFirstHitOfEachValueIsKept() {
        final List<SearchHit> sorted = new ArrayList<>(
            List.of(hit("a1", "ann"), hit("b1", "bob"), hit("a2", "ann"), hit("n1", null), hit("b2", "bob"), hit("n2", null))
        );
        final long removed = SearchMerge.collapse(sorted, new SearchSourceBuilder().collapse(new CollapseBuilder("user")));
        assertEquals(List.of("a1", "b1", "n1"), ids(sorted));
        assertTrue("the repeats' bytes are given back", removed > 0);
    }

    public void testASearchThatDoesNotCollapseKeepsEveryHit() {
        final List<SearchHit> sorted = new ArrayList<>(List.of(hit("a1", "ann"), hit("a2", "ann")));
        assertEquals(0L, SearchMerge.collapse(sorted, new SearchSourceBuilder()));
        assertEquals(List.of("a1", "a2"), ids(sorted));
    }
}
