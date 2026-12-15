/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexCommit;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.MockScriptPlugin;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptException;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.test.ESIntegTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * Exercises bulks that contain updates with pre-resolution of the targeted documents forced on, while refreshes, flushes and
 * force merges churn the readers the pre-resolved documents were read from.
 *
 * <p>Every document is owned by a single writer in {@link #testOwnedDocumentsFollowSequentialModel}, so each item's outcome is
 * fully determined by applying the bulk's items in order to a local model: that checks that a pre-resolved read never shadows
 * an earlier write of the same bulk, that no-op detection and conflict checks see current data, and that failing items release
 * what they hold. {@link #testContendedIncrementsAreNeitherLostNorDuplicated} races writers on the same documents and checks
 * the final counters against acknowledged increments.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 2)
public class BulkPreResolvedUpdatesStressIT extends ESIntegTestCase {

    private static final int FIELD_POOL = 40;
    private static final int IDS_PER_WRITER = 25;
    private static final String INCREMENT = "increment counter";
    private static final String NOOP = "noop";
    private static final String DELETE = "delete";
    private static final String BOOM = "boom";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(StressScriptPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(PreResolvedUpdates.PRE_RESOLVE_BULK_UPDATES.getKey(), true)
            .build();
    }

    public static class StressScriptPlugin extends MockScriptPlugin {
        @Override
        @SuppressWarnings("unchecked")
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            final Map<String, Function<Map<String, Object>, Object>> scripts = new HashMap<>();
            scripts.put(INCREMENT, vars -> {
                final Map<String, Object> source = (Map<String, Object>) ((Map<String, Object>) vars.get("ctx")).get("_source");
                return source.put("counter", counter(source) + 1);
            });
            scripts.put(NOOP, vars -> ((Map<String, Object>) vars.get("ctx")).put("op", "none"));
            scripts.put(DELETE, vars -> ((Map<String, Object>) vars.get("ctx")).put("op", "delete"));
            scripts.put(BOOM, vars -> { throw new ScriptException("boom", null, Collections.emptyList(), BOOM, MockScriptPlugin.NAME); });
            return scripts;
        }
    }

    public void testPreResolutionIsActive() {
        final String index = randomIdentifier();
        assertAcked(prepareCreate(index).setSettings(indexSettings(1, 0)));
        ensureGreen(index);
        final int docs = randomIntBetween(5, 20);
        final BulkRequest initial = new BulkRequest();
        for (int i = 0; i < docs; i++) {
            initial.add(new IndexRequest(index).id("doc-" + i).source(Map.of("counter", 0, "v", 0)));
        }
        assertNoBulkFailures(client().bulk(initial).actionGet());
        refresh(index);

        final BulkRequest updates = new BulkRequest();
        for (int i = 0; i < docs; i++) {
            updates.add(new UpdateRequest(index, "doc-" + i).script(script(INCREMENT)));
        }
        assertNoBulkFailures(client().bulk(updates).actionGet());

        // every update resolves its document once ahead of execution and once more when it is consumed
        final long gets = indicesAdmin().prepareStats(index).clear().setGet(true).get().getTotal().getGet().getExistsCount();
        assertThat(gets, equalTo(2L * docs));
    }

    public void testOwnedDocumentsFollowSequentialModel() throws Exception {
        final String index = createStressIndex();
        final int writers = randomIntBetween(2, 4);
        final int rounds = scaledRandomIntBetween(15, 60);
        final Model[] models = new Model[writers];
        final long[] seeds = new long[writers];
        for (int i = 0; i < writers; i++) {
            models[i] = new Model();
            seeds[i] = randomLong();
        }

        withChurn(index, () -> runInParallel(writers, w -> runModelWriter(index, w, new Random(seeds[w]), rounds, models[w])));

        refresh(index);
        for (int w = 0; w < writers; w++) {
            assertMatchesModel(index, w, models[w]);
        }
        assertNoLeakedSegmentFiles(index);
    }

    public void testContendedIncrementsAreNeitherLostNorDuplicated() throws Exception {
        final String index = createStressIndex();
        final int hotDocs = randomIntBetween(2, 5);
        final BulkRequest initial = new BulkRequest();
        for (int h = 0; h < hotDocs; h++) {
            initial.add(new IndexRequest(index).id(hotId(h)).source(Map.of("counter", 0, "v", 0)));
        }
        assertNoBulkFailures(client().bulk(initial).actionGet());
        refresh(index);

        final int writers = randomIntBetween(3, 6);
        final int rounds = scaledRandomIntBetween(15, 50);
        final long[] seeds = new long[writers];
        for (int i = 0; i < writers; i++) {
            seeds[i] = randomLong();
        }
        final AtomicIntegerArray acknowledged = new AtomicIntegerArray(hotDocs);

        withChurn(
            index,
            () -> runInParallel(writers, w -> runContendedWriter(index, w, new Random(seeds[w]), rounds, hotDocs, acknowledged))
        );

        refresh(index);
        for (int h = 0; h < hotDocs; h++) {
            final GetResponse get = client().prepareGet(index, hotId(h)).get();
            assertTrue(hotId(h), get.isExists());
            assertThat("increments acknowledged for " + hotId(h), counter(get.getSourceAsMap()), equalTo(acknowledged.get(h)));
        }
        assertNoLeakedSegmentFiles(index);
    }

    private void runModelWriter(String index, int writer, Random random, int rounds, Model model) {
        final String[] ids = new String[IDS_PER_WRITER];
        for (int k = 0; k < ids.length; k++) {
            ids[k] = "w" + writer + "-" + k;
        }
        for (int round = 0; round < rounds; round++) {
            final BulkRequest bulk = new BulkRequest();
            bulk.setRefreshPolicy(random.nextInt(4) == 0 ? WriteRequest.RefreshPolicy.IMMEDIATE : WriteRequest.RefreshPolicy.NONE);
            final List<Expected> expected = new ArrayList<>();
            final Set<String> touched = new HashSet<>();
            final int items = 5 + random.nextInt(56);
            for (int i = 0; i < items; i++) {
                addRandomOperation(random, index, ids[random.nextInt(ids.length)], model, touched, bulk, expected);
            }

            final BulkResponse response = client().bulk(bulk).actionGet();
            final BulkItemResponse[] responses = response.getItems();
            assertThat(responses.length, equalTo(expected.size()));
            for (int i = 0; i < responses.length; i++) {
                final BulkItemResponse item = responses[i];
                final Expected e = expected.get(i);
                final String context = "writer " + writer + " round " + round + " item " + i + " [" + e.description + "]";
                if (e.failed) {
                    assertTrue(context + " expected a failure but got " + item.getResponse(), item.isFailed());
                    if (e.status != null) {
                        assertThat(context + ": " + item.getFailureMessage(), item.getFailure().getStatus(), equalTo(e.status));
                    }
                } else {
                    assertFalse(context + " failed unexpectedly: " + item.getFailureMessage(), item.isFailed());
                    assertThat(context, item.getResponse().getResult(), equalTo(e.result));
                    if (e.result != DocWriteResponse.Result.NOOP && e.result != DocWriteResponse.Result.NOT_FOUND) {
                        model.seqNos.put(item.getId(), new long[] { item.getResponse().getSeqNo(), item.getResponse().getPrimaryTerm() });
                    }
                }
            }
        }
    }

    private void addRandomOperation(
        Random r,
        String index,
        String id,
        Model model,
        Set<String> touched,
        BulkRequest bulk,
        List<Expected> expected
    ) {
        final Map<String, Object> current = model.docs.get(id);
        final boolean exists = current != null;
        // the sequence number is only known for documents no earlier item of this bulk has written
        final long[] seq = exists && touched.contains(id) == false ? model.seqNos.get(id) : null;
        touched.add(id);
        switch (r.nextInt(12)) {
            case 0, 1 -> {
                final Map<String, Object> source = randomSource(r);
                bulk.add(new IndexRequest(index).id(id).source(source));
                expected.add(Expected.ok(exists ? DocWriteResponse.Result.UPDATED : DocWriteResponse.Result.CREATED, "index " + id));
                model.docs.put(id, source);
            }
            case 2, 3 -> {
                final Map<String, Object> partial = randomPartial(r);
                bulk.add(new UpdateRequest(index, id).doc(partial));
                expectPartialUpdate(model, id, partial, expected, "partial update " + id);
            }
            case 4 -> {
                final Map<String, Object> partial = randomPartial(r);
                bulk.add(new UpdateRequest(index, id).doc(partial).docAsUpsert(true));
                if (exists) {
                    expectPartialUpdate(model, id, partial, expected, "doc-as-upsert update " + id);
                } else {
                    expected.add(Expected.ok(DocWriteResponse.Result.CREATED, "doc-as-upsert create " + id));
                    model.docs.put(id, new HashMap<>(partial));
                }
            }
            case 5 -> {
                final Map<String, Object> upsert = randomSource(r);
                bulk.add(new UpdateRequest(index, id).script(script(INCREMENT)).upsert(upsert));
                if (exists) {
                    expected.add(Expected.ok(DocWriteResponse.Result.UPDATED, "scripted update with upsert " + id));
                    current.put("counter", counter(current) + 1);
                } else {
                    expected.add(Expected.ok(DocWriteResponse.Result.CREATED, "scripted upsert create " + id));
                    model.docs.put(id, new HashMap<>(upsert));
                }
            }
            case 6 -> addIncrement(index, id, model, bulk, expected);
            case 7 -> {
                bulk.add(new UpdateRequest(index, id).script(script(NOOP)));
                expected.add(
                    exists ? Expected.ok(DocWriteResponse.Result.NOOP, "noop script " + id) : Expected.missing("noop script " + id)
                );
            }
            case 8 -> {
                bulk.add(new UpdateRequest(index, id).script(script(DELETE)));
                if (exists) {
                    expected.add(Expected.ok(DocWriteResponse.Result.DELETED, "delete script " + id));
                    model.docs.remove(id);
                } else {
                    expected.add(Expected.missing("delete script " + id));
                }
            }
            case 9 -> {
                bulk.add(new UpdateRequest(index, id).script(script(BOOM)));
                expected.add(exists ? Expected.failure(null, "failing script " + id) : Expected.missing("failing script " + id));
            }
            case 10 -> {
                bulk.add(new DeleteRequest(index, id));
                if (exists) {
                    expected.add(Expected.ok(DocWriteResponse.Result.DELETED, "delete " + id));
                    model.docs.remove(id);
                } else {
                    expected.add(Expected.ok(DocWriteResponse.Result.NOT_FOUND, "delete missing " + id));
                }
            }
            case 11 -> {
                if (seq == null) {
                    addIncrement(index, id, model, bulk, expected);
                } else if (r.nextBoolean()) {
                    bulk.add(new UpdateRequest(index, id).script(script(INCREMENT)).setIfSeqNo(seq[0]).setIfPrimaryTerm(seq[1]));
                    expected.add(Expected.ok(DocWriteResponse.Result.UPDATED, "update with matching if_seq_no " + id));
                    current.put("counter", counter(current) + 1);
                } else {
                    bulk.add(
                        new UpdateRequest(index, id).script(script(INCREMENT))
                            .setIfSeqNo(seq[0] + 1 + r.nextInt(5))
                            .setIfPrimaryTerm(seq[1])
                    );
                    expected.add(Expected.failure(RestStatus.CONFLICT, "update with stale if_seq_no " + id));
                }
            }
            default -> throw new AssertionError("unexpected operation");
        }
    }

    private static void addIncrement(String index, String id, Model model, BulkRequest bulk, List<Expected> expected) {
        final Map<String, Object> current = model.docs.get(id);
        bulk.add(new UpdateRequest(index, id).script(script(INCREMENT)));
        if (current == null) {
            expected.add(Expected.missing("increment " + id));
        } else {
            expected.add(Expected.ok(DocWriteResponse.Result.UPDATED, "increment " + id));
            current.put("counter", counter(current) + 1);
        }
    }

    private static void expectPartialUpdate(Model model, String id, Map<String, Object> partial, List<Expected> expected, String what) {
        final Map<String, Object> current = model.docs.get(id);
        if (current == null) {
            expected.add(Expected.missing(what));
            return;
        }
        final Map<String, Object> merged = new HashMap<>(current);
        merged.putAll(partial);
        if (merged.equals(current)) {
            expected.add(Expected.ok(DocWriteResponse.Result.NOOP, what));
        } else {
            expected.add(Expected.ok(DocWriteResponse.Result.UPDATED, what));
            model.docs.put(id, merged);
        }
    }

    private void runContendedWriter(String index, int writer, Random random, int rounds, int hotDocs, AtomicIntegerArray acknowledged) {
        for (int round = 0; round < rounds; round++) {
            final BulkRequest bulk = new BulkRequest();
            final int items = 5 + random.nextInt(46);
            final int[] hot = new int[items];
            final char[] kind = new char[items];
            for (int i = 0; i < items; i++) {
                final int x = random.nextInt(10);
                hot[i] = random.nextInt(hotDocs);
                if (x < 6) {
                    kind[i] = 'i';
                    final int retries = random.nextBoolean() ? 0 : 1 + random.nextInt(10);
                    bulk.add(new UpdateRequest(index, hotId(hot[i])).script(script(INCREMENT)).retryOnConflict(retries));
                } else if (x < 8) {
                    kind[i] = 'p';
                    bulk.add(
                        new UpdateRequest(index, hotId(hot[i])).doc(Map.of("v", random.nextInt(3))).retryOnConflict(random.nextInt(5))
                    );
                } else if (x == 8) {
                    kind[i] = 'c';
                    bulk.add(new IndexRequest(index).id("private-" + writer + "-" + random.nextInt(10)).source(randomSource(random)));
                } else {
                    kind[i] = 'm';
                    bulk.add(new UpdateRequest(index, "missing-" + random.nextInt(5)).doc(Map.of("v", 1)));
                }
            }

            final BulkItemResponse[] responses = client().bulk(bulk).actionGet().getItems();
            for (int i = 0; i < items; i++) {
                final BulkItemResponse item = responses[i];
                final String context = "writer " + writer + " round " + round + " item " + i + " kind " + kind[i];
                switch (kind[i]) {
                    case 'i' -> {
                        if (item.isFailed()) {
                            assertThat(
                                context + ": " + item.getFailureMessage(),
                                item.getFailure().getStatus(),
                                equalTo(RestStatus.CONFLICT)
                            );
                        } else {
                            assertThat(context, item.getResponse().getResult(), equalTo(DocWriteResponse.Result.UPDATED));
                            acknowledged.incrementAndGet(hot[i]);
                        }
                    }
                    case 'p' -> {
                        if (item.isFailed()) {
                            assertThat(
                                context + ": " + item.getFailureMessage(),
                                item.getFailure().getStatus(),
                                equalTo(RestStatus.CONFLICT)
                            );
                        } else {
                            final var result = item.getResponse().getResult();
                            assertTrue(
                                context + " " + result,
                                result == DocWriteResponse.Result.UPDATED || result == DocWriteResponse.Result.NOOP
                            );
                        }
                    }
                    case 'c' -> assertFalse(context + ": " + item.getFailureMessage(), item.isFailed());
                    case 'm' -> {
                        assertTrue(context, item.isFailed());
                        assertThat(context, item.getFailure().getStatus(), equalTo(RestStatus.NOT_FOUND));
                    }
                    default -> throw new AssertionError("unexpected kind " + kind[i]);
                }
            }
        }
    }

    private void assertMatchesModel(String index, int writer, Model model) {
        for (int k = 0; k < IDS_PER_WRITER; k++) {
            final String id = "w" + writer + "-" + k;
            final GetResponse get = client().prepareGet(index, id).get();
            final Map<String, Object> expected = model.docs.get(id);
            if (expected == null) {
                assertFalse(id + " should not exist but has " + get.getSourceAsString(), get.isExists());
            } else {
                assertTrue(id + " should exist", get.isExists());
                assertThat(id, get.getSourceAsMap(), equalTo(expected));
            }
        }
    }

    private String createStressIndex() {
        final String index = randomIdentifier();
        assertAcked(
            prepareCreate(index).setSettings(
                indexSettings(randomIntBetween(1, 3), randomIntBetween(0, 1)).put(
                    IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(),
                    randomFrom("-1", "20ms", "1s")
                )
            )
        );
        ensureGreen(index);
        return index;
    }

    /** Runs {@code body} while another thread keeps replacing the readers and segments the pre-resolved documents live in. */
    private void withChurn(String index, Runnable body) throws InterruptedException {
        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Random random = new Random(randomLong());
        final Thread churn = new Thread(() -> {
            try {
                while (stop.get() == false) {
                    switch (random.nextInt(5)) {
                        case 0, 1 -> indicesAdmin().prepareRefresh(index).get();
                        case 2 -> indicesAdmin().prepareFlush(index).get();
                        case 3 -> indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1 + random.nextInt(2)).get();
                        case 4 -> safeSleep(random.nextInt(10));
                        default -> throw new AssertionError("unexpected action");
                    }
                }
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "TEST-churn");
        churn.start();
        try {
            body.run();
        } finally {
            stop.set(true);
            churn.join();
        }
        assertNull("churn thread failed: " + failure.get(), failure.get());
    }

    /**
     * Once the index is quiet, a merge down to one segment must leave no segment file behind that no commit refers to: a searcher
     * that was never released would keep the files of the segments it read alive.
     */
    private void assertNoLeakedSegmentFiles(String index) throws Exception {
        indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
        assertBusy(() -> {
            flush(index);
            refresh(index);
            for (IndicesService indicesService : internalCluster().getInstances(IndicesService.class)) {
                final IndexService indexService = indicesService.indexService(resolveIndex(index));
                if (indexService == null) {
                    continue;
                }
                for (IndexShard shard : indexService) {
                    assertNoUnreferencedSegmentFiles(shard);
                }
            }
        });
    }

    private static void assertNoUnreferencedSegmentFiles(IndexShard shard) throws IOException {
        final Store store = shard.store();
        final Set<String> referenced = new HashSet<>();
        for (IndexCommit commit : DirectoryReader.listCommits(store.directory())) {
            referenced.addAll(commit.getFileNames());
        }
        for (String file : store.directory().listAll()) {
            if (file.startsWith("_")) {
                assertTrue("segment file [" + file + "] of " + shard.shardId() + " is held by no commit", referenced.contains(file));
            }
        }
    }

    private static void assertNoBulkFailures(BulkResponse response) {
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    private static Script script(String name) {
        return new Script(ScriptType.INLINE, MockScriptPlugin.NAME, name, Collections.emptyMap());
    }

    private static String hotId(int h) {
        return "hot-" + h;
    }

    private static int counter(Map<String, Object> source) {
        return ((Number) source.getOrDefault("counter", 0)).intValue();
    }

    private static Map<String, Object> randomSource(Random r) {
        final Map<String, Object> source = new HashMap<>();
        source.put("counter", r.nextInt(5));
        source.put("v", r.nextInt(3));
        if (r.nextBoolean()) {
            source.put("f" + r.nextInt(FIELD_POOL), r.nextInt(2));
        }
        return source;
    }

    private static Map<String, Object> randomPartial(Random r) {
        final Map<String, Object> partial = new HashMap<>();
        partial.put("v", r.nextInt(3));
        if (r.nextBoolean()) {
            partial.put("f" + r.nextInt(FIELD_POOL), r.nextInt(2));
        }
        return partial;
    }

    private static final class Model {
        final Map<String, Map<String, Object>> docs = new HashMap<>();
        final Map<String, long[]> seqNos = new HashMap<>();
    }

    private record Expected(boolean failed, RestStatus status, DocWriteResponse.Result result, String description) {
        static Expected ok(DocWriteResponse.Result result, String description) {
            return new Expected(false, null, result, description);
        }

        static Expected failure(RestStatus status, String description) {
            return new Expected(true, status, null, description);
        }

        static Expected missing(String description) {
            return failure(RestStatus.NOT_FOUND, description);
        }
    }
}
