/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

import com.sun.management.ThreadMXBean;
import org.apache.lucene.index.Term;
import org.apache.lucene.util.BytesRef;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.bytes.CompositeBytesReference;
import org.opensearch.core.xcontent.MediaTypeRegistry;
import org.opensearch.index.mapper.SourceToParse;
import org.opensearch.index.mapper.Uid;

import java.lang.management.ManagementFactory;
import java.util.Arrays;

/** Java staging only. Compile with the spike, run with either server first. */
public class IngestProfile {
    private static final ThreadMXBean BEAN = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static volatile Object sourceSink;
    private static volatile Object idSink;
    private static volatile Object termSink;
    private static final String[] IDS = { "123456789012345", "YWJj", "document-\u2603-514" };

    private static void stage(BytesReference input, String id, boolean patched) {
        SourceToParse source = new SourceToParse("test", id, input, MediaTypeRegistry.JSON);
        sourceSink = source.source().toBytesRef();
        BytesRef encoded = patched ? source.uid().bytes() : Uid.encodeId(source.id());
        idSink = patched && encoded.offset == 0 && encoded.length == encoded.bytes.length
            ? encoded.bytes
            : Arrays.copyOfRange(encoded.bytes, encoded.offset, encoded.offset + encoded.length);
        termSink = patched && source.id().equals(id) ? source.uid() : new Term("_id", Uid.encodeId(id));
    }

    public static void main(String[] args) {
        boolean patched = args[0].equals("spike");
        for (int size : new int[] { 1024, 65536 }) {
            byte[] bytes = new byte[size + 4];
            Arrays.fill(bytes, (byte) 42);
            int count = size == 1024 ? 150000 : 4000;
            for (boolean split : new boolean[] { false, true }) {
                BytesReference input = split
                    ? CompositeBytesReference.of(new BytesArray(bytes, 2, size / 2), new BytesArray(bytes, 2 + size / 2, size / 2))
                    : new BytesArray(bytes, 2, size);
                int loops = split ? count : 200000;
                for (int round = -4; round < 7; round++) {
                    long cpu = BEAN.getCurrentThreadCpuTime();
                    long allocated = BEAN.getCurrentThreadAllocatedBytes();
                    for (int i = 0; i < loops; i++) {
                        stage(input, IDS[i % IDS.length], patched);
                    }
                    long total = BEAN.getCurrentThreadAllocatedBytes() - allocated;
                    long elapsed = BEAN.getCurrentThreadCpuTime() - cpu;
                    if (round >= 0) {
                        System.out.println(args[0] + " " + size + " " + split + " " + elapsed / loops + " " + total / loops);
                    }
                }
            }
        }
    }
}
