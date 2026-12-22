/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.http;

/** Transport resources owned while preparing headers or waiting in the HTTP pipeline. */
public interface PendingHttpResponse extends HttpResponse {
    /** Release when the response is discarded before the pipeline hands its delegate to the outbound writer. */
    void releaseBeforeSend();
}
