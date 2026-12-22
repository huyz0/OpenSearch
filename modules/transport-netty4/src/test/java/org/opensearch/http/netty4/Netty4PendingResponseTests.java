/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http.netty4;

import org.apache.logging.log4j.LogManager;
import org.opensearch.core.common.bytes.DirectResponseBytes;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.http.HttpPipelinedResponse;
import org.opensearch.test.OpenSearchTestCase;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicInteger;

import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;

public class Netty4PendingResponseTests extends OpenSearchTestCase {
    public void testFailedHeaderFactoryReleasesDirectResponse() {
        AtomicInteger retained = new AtomicInteger();
        AtomicInteger released = new AtomicInteger();
        DirectResponseBytes body = new DirectResponseBytes(new ByteBuffer[] { ByteBuffer.allocateDirect(8) }) {
            @Override
            public void retainTransport() {
                retained.incrementAndGet();
            }

            @Override
            public void releaseTransport() {
                released.incrementAndGet();
            }
        };
        Netty4HttpRequest request = new Netty4HttpRequest(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"), version -> {
            throw new IllegalArgumentException("invalid header");
        });
        try {
            expectThrows(IllegalArgumentException.class, () -> request.createResponse(RestStatus.OK, body));
            assertEquals(1, retained.get());
            assertEquals(1, released.get());
        } finally {
            request.release();
        }
    }

    private HttpPipelinedResponse pending(int sequence, AtomicInteger refs) {
        DirectResponseBytes body = new DirectResponseBytes(new ByteBuffer[] { ByteBuffer.allocateDirect(8) }) {
            @Override
            public void retainTransport() {
                refs.incrementAndGet();
            }

            @Override
            public void releaseTransport() {
                refs.decrementAndGet();
            }
        };
        return new HttpPipelinedResponse(
            sequence,
            new Netty4HttpResponse(new DefaultHttpHeaders(), HttpVersion.HTTP_1_1, RestStatus.OK, body)
        );
    }

    public void testDiscardQueuedResponsesOnCloseDisconnectAndOverflow() {
        for (int mode = 0; mode < 3; mode++) {
            AtomicInteger refs = new AtomicInteger();
            EmbeddedChannel channel = new EmbeddedChannel(new Netty4HttpPipeliningHandler(LogManager.getLogger(getClass()), 1));
            try {
                HttpPipelinedResponse waiting = pending(1, refs);
                ChannelPromise promise = channel.newPromise();
                channel.writeAndFlush(waiting, promise);
                assertEquals(1, refs.get());
                assertFalse(promise.isDone());
                if (mode == 0) {
                    channel.close();
                } else if (mode == 1) {
                    channel.pipeline().fireChannelInactive();
                } else {
                    ChannelPromise rejected = channel.newPromise();
                    channel.writeAndFlush(pending(2, refs), rejected);
                    assertNotNull(rejected.cause());
                }
                assertNotNull(promise.cause());
                assertEquals(0, refs.get());
                waiting.releaseBeforeSend();
                assertFalse(waiting.claimForWrite());
                assertEquals(0, refs.get());
            } finally {
                channel.finishAndReleaseAll();
            }
        }
    }

    public void testClaimedResponseReleasedOnlyByOutboundBuffer() {
        AtomicInteger refs = new AtomicInteger();
        EmbeddedChannel channel = new EmbeddedChannel(new Netty4HttpPipeliningHandler(LogManager.getLogger(getClass()), 1));
        try {
            HttpPipelinedResponse response = pending(0, refs);
            assertTrue(channel.writeOutbound(response));
            response.releaseBeforeSend();
            assertEquals(1, refs.get());
            Netty4HttpResponse written = channel.readOutbound();
            written.release();
            assertEquals(0, refs.get());
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
