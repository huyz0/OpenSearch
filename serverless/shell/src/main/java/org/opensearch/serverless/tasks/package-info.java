/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/**
 * Background tasks: the operations a caller started with {@code wait_for_completion=false}, held in this node's memory
 * while they run and for a while after, so {@code GET /_tasks/{id}} can read and cancel them. Nothing here touches the
 * object store.
 */
package org.opensearch.serverless.tasks;
