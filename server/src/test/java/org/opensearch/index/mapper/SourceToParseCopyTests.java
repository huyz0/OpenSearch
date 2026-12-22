/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.index.mapper;

import org.apache.lucene.index.Term;
import org.apache.lucene.util.BytesRef;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.bytes.CompositeBytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.test.OpenSearchTestCase;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;

public class SourceToParseCopyTests extends OpenSearchTestCase {
    public void testBorrowSourceAndUid() {
        byte[] backing = { 0, '{', '}', 0 };
        for (String id : new String[] { "12345", "YWJj", "doc-\u2603" }) {
            SourceToParse source = new SourceToParse("test", id, new BytesArray(backing, 1, 2), MediaTypeRegistry.JSON);
            BytesRef slice = source.source().toBytesRef();
            assertSame(backing, slice.bytes);
            assertEquals(1, slice.offset);
            assertEquals(2, slice.length);
            Term uid = source.uid();
            assertEquals(IdFieldMapper.NAME, uid.field());
            assertEquals(Uid.encodeId(id), uid.bytes());
            assertSame(uid, source.uid());
        }
    }

    public void testConcurrentUidReaders() throws Exception {
        SourceToParse source = new SourceToParse("test", "doc-\u2603", new BytesArray("{}"), MediaTypeRegistry.JSON);
        Term expected = new Term(IdFieldMapper.NAME, Uid.encodeId(source.id()));
        CountDownLatch start = new CountDownLatch(1);
        FutureTask<Term> reader = new FutureTask<>(() -> {
            start.await();
            Term term = source.uid();
            assertEquals(expected, term);
            return term;
        });
        Thread thread = new Thread(reader);
        thread.start();
        try {
            start.countDown();
            assertEquals(expected, source.uid());
            assertEquals(expected, reader.get());
        } finally {
            thread.join();
        }
        // Racing initializations may create distinct, equivalent terms. Subsequent calls reuse the cached term.
        assertSame(source.uid(), source.uid());
    }

    public void testCompositeSourceIsCompactAndIndependent() {
        byte[] left = { 0, '{', 0 };
        BytesReference parts = CompositeBytesReference.of(
            new BytesArray(left, 1, 1),
            BytesArray.EMPTY,
            CompositeBytesReference.of(new BytesArray(" "), new BytesArray("}"))
        );
        SourceToParse source = new SourceToParse("test", "1", parts, MediaTypeRegistry.JSON);
        left[1] = 0;
        BytesRef result = source.source().toBytesRef();
        assertEquals(new BytesRef("{ }"), result);
        assertEquals(result.length, result.bytes.length);
        assertSame(result.bytes, source.source().toBytesRef().bytes);
    }
}
