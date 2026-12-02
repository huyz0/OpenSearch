/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.serverless.tasks;

import org.opensearch.common.xcontent.XContentHelper;
import org.opensearch.common.xcontent.XContentType;
import org.opensearch.core.common.bytes.BytesArray;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.test.OpenSearchTestCase;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** A node's background tasks: bounded, read and cancelled by id, kept an hour after they end. */
public class BackgroundTasksTests extends OpenSearchTestCase {

    private final AtomicLong nanos = new AtomicLong(1_000L);
    private final BackgroundTasks tasks = new BackgroundTasks("n1", nanos::get, () -> 1_700_000_000_000L);

    private static Map<String, Object> parse(TaskAnswers.Answer answer) {
        return XContentHelper.convertToMap(answer.body(), false, XContentType.JSON).v2();
    }

    private static long number(BackgroundTask task) {
        return Long.parseLong(task.taskId().substring(task.taskId().indexOf(':') + 1));
    }

    public void testADiscardedTaskFreesItsSlotAndIsGone() throws Exception {
        final BackgroundTask kept = tasks.start("a", "kept");
        for (int i = 1; i < BackgroundTasks.MAX_RUNNING; i++) {
            tasks.start("a", "held");
        }
        expectThrows(BackgroundTasks.TooManyTasks.class, () -> tasks.start("a", "one too many"));
        final BackgroundTask refused = tasks.running().get(BackgroundTasks.MAX_RUNNING - 1);
        tasks.discard(refused);
        assertTrue(tasks.get(number(refused)).isEmpty());
        tasks.discard(refused);
        assertEquals("discarding twice frees one slot", BackgroundTasks.MAX_RUNNING - 1, tasks.running().size());
        tasks.start("a", "fits again");
        expectThrows(BackgroundTasks.TooManyTasks.class, () -> tasks.start("a", "full again"));
        tasks.finish(kept, new BytesArray("{}"), () -> new BytesArray("{}"));
        tasks.discard(kept);
        tasks.start("a", "the slot an ended task freed");
        expectThrows(BackgroundTasks.TooManyTasks.class, () -> tasks.start("a", "an ended task frees only one"));
    }

    public void testATaskIsReadRunningThenWithItsAnswer() throws Exception {
        final BackgroundTask task = tasks.start("indices:data/write/delete/byquery", "delete-by-query [alpha]");
        assertEquals("ids start from the node's start time", "n1:1700000000000", task.taskId());
        Map<String, Object> read = parse(TaskAnswers.answer(tasks, TaskAnswers.Op.GET, number(task)));
        assertEquals(false, read.get("completed"));
        assertEquals("indices:data/write/delete/byquery", ((Map<?, ?>) read.get("task")).get("action"));
        assertFalse(read.containsKey("response"));
        assertEquals(
            1,
            ((Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) parse(TaskAnswers.list(tasks, new String[0])).get("nodes")).get("n1")).get("tasks"))
                .size()
        );

        tasks.finish(task, new BytesArray("{\"deleted\":3}"), () -> new BytesArray("{}"));
        read = parse(TaskAnswers.answer(tasks, TaskAnswers.Op.GET, number(task)));
        assertEquals(true, read.get("completed"));
        assertEquals(3, ((Map<?, ?>) read.get("response")).get("deleted"));
        assertTrue(
            "an ended task is not listed",
            ((Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) parse(TaskAnswers.list(tasks, new String[0])).get("nodes")).get("n1")).get("tasks"))
                .isEmpty()
        );
    }

    public void testAFailedTaskCarriesItsError() throws Exception {
        final BackgroundTask task = tasks.start("a", "d");
        tasks.fail(task, new BytesArray("{\"type\":\"script_exception\",\"reason\":\"boom\"}"));
        final Map<String, Object> read = parse(TaskAnswers.answer(tasks, TaskAnswers.Op.GET, number(task)));
        assertEquals(true, read.get("completed"));
        assertEquals("script_exception", ((Map<?, ?>) read.get("error")).get("type"));
    }

    public void testCancelSetsTheFlagAndAnEndedOrUnknownTaskIs404() throws Exception {
        final BackgroundTask task = tasks.start("a", "d");
        final TaskAnswers.Answer cancelled = TaskAnswers.answer(tasks, TaskAnswers.Op.CANCEL, number(task));
        assertEquals(RestStatus.OK, cancelled.status());
        assertTrue(task.isCancelled());
        tasks.finish(task, new BytesArray("{}"), () -> new BytesArray("{}"));
        assertEquals(RestStatus.NOT_FOUND, TaskAnswers.answer(tasks, TaskAnswers.Op.CANCEL, number(task)).status());
        assertEquals(RestStatus.NOT_FOUND, TaskAnswers.answer(tasks, TaskAnswers.Op.GET, 42L).status());
    }

    public void testRunningTasksAreBounded() throws Exception {
        for (int i = 0; i < BackgroundTasks.MAX_RUNNING; i++) {
            tasks.start("a", "d" + i);
        }
        expectThrows(BackgroundTasks.TooManyTasks.class, () -> tasks.start("a", "one too many"));
        tasks.finish(tasks.running().get(0), new BytesArray("{}"), () -> new BytesArray("{}"));
        assertNotNull("an ended task frees its slot", tasks.start("a", "again"));
    }

    public void testOnlyTheNewestEndedTasksAreKeptAndOnlyForAnHour() throws Exception {
        final BackgroundTask first = tasks.start("a", "first");
        tasks.finish(first, new BytesArray("{}"), () -> new BytesArray("{}"));
        for (int i = 0; i < BackgroundTasks.MAX_FINISHED; i++) {
            tasks.finish(tasks.start("a", "d"), new BytesArray("{}"), () -> new BytesArray("{}"));
        }
        assertTrue("the oldest past the cap is gone", tasks.get(number(first)).isEmpty());
        final BackgroundTask last = tasks.start("a", "last");
        tasks.finish(last, new BytesArray("{}"), () -> new BytesArray("{}"));
        assertTrue(tasks.get(number(last)).isPresent());
        nanos.addAndGet(BackgroundTasks.TTL_NANOS + 1);
        assertTrue("an hour after it ended it is gone", tasks.get(number(last)).isEmpty());
    }

    public void testALargeAnswerKeepsItsCountsAndALargeErrorIsReplaced() throws Exception {
        final BackgroundTask task = tasks.start("a", "d");
        final String big = "{\"failures\":\"" + "x".repeat(BackgroundTasks.MAX_ENTRY_BYTES) + "\"}";
        tasks.finish(task, new BytesArray(big), () -> new BytesArray("{\"deleted\":1}"));
        assertEquals(Map.of("deleted", 1), parse(TaskAnswers.answer(tasks, TaskAnswers.Op.GET, number(task))).get("response"));
        final BackgroundTask failing = tasks.start("a", "d");
        tasks.fail(failing, new BytesArray("{\"type\":\"t\",\"reason\":\"" + "x".repeat(BackgroundTasks.MAX_ENTRY_BYTES) + "\"}"));
        assertEquals(
            "task_failed",
            ((Map<?, ?>) parse(TaskAnswers.answer(tasks, TaskAnswers.Op.GET, number(failing))).get("error")).get("type")
        );
    }
}
