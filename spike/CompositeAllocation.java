/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

import com.sun.management.ThreadMXBean;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.common.bytes.BytesReference;
import org.opensearch.core.common.bytes.CompositeBytesReference;

import java.lang.management.ManagementFactory;
import java.util.Arrays;

/** Run in separate JVMs with stock and patched opensearch-core first on the classpath. */
public class CompositeAllocation {
    private static volatile Object sink;

    public static void main(String[] args) {
        byte[] a = new byte[65540];
        Arrays.fill(a, (byte) 42);
        BytesReference parts = CompositeBytesReference.of(
            new BytesArray(a, 2, 32768),
            BytesArray.EMPTY,
            CompositeBytesReference.of(new BytesArray(a, 32770, 32766), new BytesArray(a, 65536, 2))
        );
        ThreadMXBean bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        for (int i = 0; i < 2000; i++) {
            sink = parts.toBytesRef();
        }
        long start = bean.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < 4000; i++) {
            sink = parts.toBytesRef();
        }
        System.out.println((bean.getCurrentThreadAllocatedBytes() - start) / 4000 + " bytes/op");
    }
}
