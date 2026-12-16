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
import java.util.function.ToIntFunction;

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

    private static final int DYNAMIC_FIELD_POOL_SIZE = 40;
    private static final int DOCS_PER_WRITER = 25;
    private static final int PRIVATE_DOCS_PER_CONTENDED_WRITER = 10;
    private static final int MISSING_DOC_POOL_SIZE = 5;
    private static final int MIN_ITEMS_PER_OWNED_BULK = 5;
    private static final int MAX_ITEMS_PER_OWNED_BULK = 60;
    private static final int MIN_ITEMS_PER_CONTENDED_BULK = 5;
    private static final int MAX_ITEMS_PER_CONTENDED_BULK = 50;
    private static final int MAX_RETRY_ON_CONFLICT = 10;
    private static final int MAX_STALE_SEQ_NO_OFFSET = 5;

    private static final String INCREMENT_SCRIPT = "increment counter";
    private static final String NOOP_SCRIPT = "noop";
    private static final String DELETE_SCRIPT = "delete";
    private static final String FAILING_SCRIPT = "boom";

    /** What a writer that owns its documents can do to one of them; the weight is the relative frequency. */
    private enum OwnedDocOperation {
        INDEX(2),
        PARTIAL_UPDATE(2),
        PARTIAL_UPDATE_AS_UPSERT(1),
        SCRIPTED_INCREMENT_WITH_UPSERT(1),
        SCRIPTED_INCREMENT(1),
        SCRIPTED_NOOP(1),
        SCRIPTED_DELETE(1),
        FAILING_SCRIPT(1),
        DELETE(1),
        SCRIPTED_INCREMENT_IF_SEQ_NO_MATCHES(1);

        private final int weight;

        OwnedDocOperation(int weight) {
            this.weight = weight;
        }

        static OwnedDocOperation pick(Random random) {
            return pickWeighted(random, values(), operation -> operation.weight);
        }
    }

    /** What a writer that shares its documents with other writers can do; the weight is the relative frequency. */
    private enum ContendedOperation {
        INCREMENT_HOT_DOC(6),
        PARTIAL_UPDATE_HOT_DOC(2),
        INDEX_PRIVATE_DOC(1),
        UPDATE_MISSING_DOC(1);

        private final int weight;

        ContendedOperation(int weight) {
            this.weight = weight;
        }

        static ContendedOperation pick(Random random) {
            return pickWeighted(random, values(), operation -> operation.weight);
        }
    }

    /** What the background thread does to replace the readers and segments the pre-resolved documents were read from. */
    private enum ChurnAction {
        REFRESH(2),
        FLUSH(1),
        FORCE_MERGE(1),
        PAUSE(1);

        private final int weight;

        ChurnAction(int weight) {
            this.weight = weight;
        }

        static ChurnAction pick(Random random) {
            return pickWeighted(random, values(), action -> action.weight);
        }
    }

    private static <T> T pickWeighted(Random random, T[] candidates, ToIntFunction<T> weightOf) {
        int totalWeight = 0;
        for (T candidate : candidates) {
            totalWeight += weightOf.applyAsInt(candidate);
        }
        int remaining = random.nextInt(totalWeight);
        for (T candidate : candidates) {
            remaining -= weightOf.applyAsInt(candidate);
            if (remaining < 0) {
                return candidate;
            }
        }
        throw new AssertionError("unreachable");
    }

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
            scripts.put(INCREMENT_SCRIPT, vars -> {
                final Map<String, Object> source = (Map<String, Object>) ((Map<String, Object>) vars.get("ctx")).get("_source");
                return source.put("counter", counterOf(source) + 1);
            });
            scripts.put(NOOP_SCRIPT, vars -> ((Map<String, Object>) vars.get("ctx")).put("op", "none"));
            scripts.put(DELETE_SCRIPT, vars -> ((Map<String, Object>) vars.get("ctx")).put("op", "delete"));
            scripts.put(FAILING_SCRIPT, vars -> {
                throw new ScriptException("boom", null, Collections.emptyList(), FAILING_SCRIPT, MockScriptPlugin.NAME);
            });
            return scripts;
        }
    }

    public void testPreResolutionIsActive() {
        final String index = randomIdentifier();
        assertAcked(prepareCreate(index).setSettings(indexSettings(1, 0)));
        ensureGreen(index);
        final int docCount = randomIntBetween(5, 20);
        final BulkRequest initialBulk = new BulkRequest();
        for (int doc = 0; doc < docCount; doc++) {
            initialBulk.add(new IndexRequest(index).id("doc-" + doc).source(Map.of("counter", 0, "v", 0)));
        }
        assertNoBulkFailures(client().bulk(initialBulk).actionGet());
        refresh(index);

        final BulkRequest updateBulk = new BulkRequest();
        for (int doc = 0; doc < docCount; doc++) {
            updateBulk.add(new UpdateRequest(index, "doc-" + doc).script(script(INCREMENT_SCRIPT)));
        }
        assertNoBulkFailures(client().bulk(updateBulk).actionGet());

        // every update resolves its document once ahead of execution and once more when it is consumed
        final long existsGetCount = indicesAdmin().prepareStats(index).clear().setGet(true).get().getTotal().getGet().getExistsCount();
        assertThat(existsGetCount, equalTo(2L * docCount));
    }

    public void testOwnedDocumentsFollowSequentialModel() throws Exception {
        final String index = createStressIndex();
        final int writerCount = randomIntBetween(2, 4);
        final int roundsPerWriter = scaledRandomIntBetween(15, 60);
        final SequentialModel[] modelPerWriter = new SequentialModel[writerCount];
        final long[] seedPerWriter = new long[writerCount];
        for (int writer = 0; writer < writerCount; writer++) {
            modelPerWriter[writer] = new SequentialModel();
            seedPerWriter[writer] = randomLong();
        }

        withChurn(
            index,
            () -> runInParallel(
                writerCount,
                writer -> runOwnedDocsWriter(index, writer, new Random(seedPerWriter[writer]), roundsPerWriter, modelPerWriter[writer])
            )
        );

        refresh(index);
        for (int writer = 0; writer < writerCount; writer++) {
            assertMatchesModel(index, writer, modelPerWriter[writer]);
        }
        assertNoLeakedSegmentFiles(index);
    }

    public void testContendedIncrementsAreNeitherLostNorDuplicated() throws Exception {
        final String index = createStressIndex();
        final int hotDocCount = randomIntBetween(2, 5);
        final BulkRequest initialBulk = new BulkRequest();
        for (int hotDoc = 0; hotDoc < hotDocCount; hotDoc++) {
            initialBulk.add(new IndexRequest(index).id(hotDocId(hotDoc)).source(Map.of("counter", 0, "v", 0)));
        }
        assertNoBulkFailures(client().bulk(initialBulk).actionGet());
        refresh(index);

        final int writerCount = randomIntBetween(3, 6);
        final int roundsPerWriter = scaledRandomIntBetween(15, 50);
        final long[] seedPerWriter = new long[writerCount];
        for (int writer = 0; writer < writerCount; writer++) {
            seedPerWriter[writer] = randomLong();
        }
        final AtomicIntegerArray acknowledgedIncrementsPerHotDoc = new AtomicIntegerArray(hotDocCount);

        withChurn(
            index,
            () -> runInParallel(
                writerCount,
                writer -> runContendedWriter(
                    index,
                    writer,
                    new Random(seedPerWriter[writer]),
                    roundsPerWriter,
                    hotDocCount,
                    acknowledgedIncrementsPerHotDoc
                )
            )
        );

        refresh(index);
        for (int hotDoc = 0; hotDoc < hotDocCount; hotDoc++) {
            final GetResponse getResponse = client().prepareGet(index, hotDocId(hotDoc)).get();
            assertTrue(hotDocId(hotDoc), getResponse.isExists());
            assertThat(
                "increments acknowledged for " + hotDocId(hotDoc),
                counterOf(getResponse.getSourceAsMap()),
                equalTo(acknowledgedIncrementsPerHotDoc.get(hotDoc))
            );
        }
        assertNoLeakedSegmentFiles(index);
    }

    private void runOwnedDocsWriter(String index, int writer, Random random, int rounds, SequentialModel model) {
        final String[] ownedDocIds = new String[DOCS_PER_WRITER];
        for (int doc = 0; doc < ownedDocIds.length; doc++) {
            ownedDocIds[doc] = ownedDocId(writer, doc);
        }
        for (int round = 0; round < rounds; round++) {
            final BulkRequest bulk = new BulkRequest();
            bulk.setRefreshPolicy(random.nextInt(4) == 0 ? WriteRequest.RefreshPolicy.IMMEDIATE : WriteRequest.RefreshPolicy.NONE);
            final List<ExpectedOutcome> expectedOutcomes = new ArrayList<>();
            final Set<String> idsTouchedInBulk = new HashSet<>();
            final int itemCount = between(random, MIN_ITEMS_PER_OWNED_BULK, MAX_ITEMS_PER_OWNED_BULK);
            for (int item = 0; item < itemCount; item++) {
                final String docId = ownedDocIds[random.nextInt(ownedDocIds.length)];
                addRandomOperation(random, index, docId, model, idsTouchedInBulk, bulk, expectedOutcomes);
            }

            final BulkItemResponse[] itemResponses = client().bulk(bulk).actionGet().getItems();
            assertThat(itemResponses.length, equalTo(expectedOutcomes.size()));
            for (int itemIndex = 0; itemIndex < itemResponses.length; itemIndex++) {
                final BulkItemResponse itemResponse = itemResponses[itemIndex];
                final ExpectedOutcome expected = expectedOutcomes.get(itemIndex);
                final String itemDescription = "writer "
                    + writer
                    + " round "
                    + round
                    + " item "
                    + itemIndex
                    + " ["
                    + expected.description()
                    + "]";
                if (expected.failed()) {
                    assertTrue(itemDescription + " expected a failure but got " + itemResponse.getResponse(), itemResponse.isFailed());
                    if (expected.failureStatus() != null) {
                        assertThat(
                            itemDescription + ": " + itemResponse.getFailureMessage(),
                            itemResponse.getFailure().getStatus(),
                            equalTo(expected.failureStatus())
                        );
                    }
                } else {
                    assertFalse(itemDescription + " failed unexpectedly: " + itemResponse.getFailureMessage(), itemResponse.isFailed());
                    final DocWriteResponse.Result result = itemResponse.getResponse().getResult();
                    assertThat(itemDescription, result, equalTo(expected.result()));
                    final boolean wroteNewDocVersion = result != DocWriteResponse.Result.NOOP
                        && result != DocWriteResponse.Result.NOT_FOUND;
                    if (wroteNewDocVersion) {
                        model.seqNoAndTermById.put(
                            itemResponse.getId(),
                            new SeqNoAndTerm(itemResponse.getResponse().getSeqNo(), itemResponse.getResponse().getPrimaryTerm())
                        );
                    }
                }
            }
        }
    }

    private void addRandomOperation(
        Random random,
        String index,
        String docId,
        SequentialModel model,
        Set<String> idsTouchedInBulk,
        BulkRequest bulk,
        List<ExpectedOutcome> expectedOutcomes
    ) {
        final Map<String, Object> currentSource = model.sourceById.get(docId);
        final boolean docExists = currentSource != null;
        // the sequence number is only known for documents no earlier item of this bulk has written
        final SeqNoAndTerm knownSeqNoAndTerm = docExists && idsTouchedInBulk.contains(docId) == false
            ? model.seqNoAndTermById.get(docId)
            : null;
        idsTouchedInBulk.add(docId);

        switch (OwnedDocOperation.pick(random)) {
            case INDEX -> {
                final Map<String, Object> source = randomSource(random);
                bulk.add(new IndexRequest(index).id(docId).source(source));
                expectedOutcomes.add(
                    ExpectedOutcome.succeeds(
                        docExists ? DocWriteResponse.Result.UPDATED : DocWriteResponse.Result.CREATED,
                        "index " + docId
                    )
                );
                model.sourceById.put(docId, source);
            }
            case PARTIAL_UPDATE -> {
                final Map<String, Object> partialDoc = randomPartialDoc(random);
                bulk.add(new UpdateRequest(index, docId).doc(partialDoc));
                expectPartialUpdate(model, docId, partialDoc, expectedOutcomes, "partial update " + docId);
            }
            case PARTIAL_UPDATE_AS_UPSERT -> {
                final Map<String, Object> partialDoc = randomPartialDoc(random);
                bulk.add(new UpdateRequest(index, docId).doc(partialDoc).docAsUpsert(true));
                if (docExists) {
                    expectPartialUpdate(model, docId, partialDoc, expectedOutcomes, "doc-as-upsert update " + docId);
                } else {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.CREATED, "doc-as-upsert create " + docId));
                    model.sourceById.put(docId, new HashMap<>(partialDoc));
                }
            }
            case SCRIPTED_INCREMENT_WITH_UPSERT -> {
                final Map<String, Object> upsertSource = randomSource(random);
                bulk.add(new UpdateRequest(index, docId).script(script(INCREMENT_SCRIPT)).upsert(upsertSource));
                if (docExists) {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.UPDATED, "scripted update with upsert " + docId));
                    currentSource.put("counter", counterOf(currentSource) + 1);
                } else {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.CREATED, "scripted upsert create " + docId));
                    model.sourceById.put(docId, new HashMap<>(upsertSource));
                }
            }
            case SCRIPTED_INCREMENT -> addScriptedIncrement(index, docId, model, bulk, expectedOutcomes);
            case SCRIPTED_NOOP -> {
                bulk.add(new UpdateRequest(index, docId).script(script(NOOP_SCRIPT)));
                expectedOutcomes.add(
                    docExists
                        ? ExpectedOutcome.succeeds(DocWriteResponse.Result.NOOP, "noop script " + docId)
                        : ExpectedOutcome.docMissing("noop script " + docId)
                );
            }
            case SCRIPTED_DELETE -> {
                bulk.add(new UpdateRequest(index, docId).script(script(DELETE_SCRIPT)));
                if (docExists) {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.DELETED, "delete script " + docId));
                    model.sourceById.remove(docId);
                } else {
                    expectedOutcomes.add(ExpectedOutcome.docMissing("delete script " + docId));
                }
            }
            case FAILING_SCRIPT -> {
                bulk.add(new UpdateRequest(index, docId).script(script(FAILING_SCRIPT)));
                expectedOutcomes.add(
                    docExists
                        ? ExpectedOutcome.fails(null, "failing script " + docId)
                        : ExpectedOutcome.docMissing("failing script " + docId)
                );
            }
            case DELETE -> {
                bulk.add(new DeleteRequest(index, docId));
                if (docExists) {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.DELETED, "delete " + docId));
                    model.sourceById.remove(docId);
                } else {
                    expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.NOT_FOUND, "delete missing " + docId));
                }
            }
            case SCRIPTED_INCREMENT_IF_SEQ_NO_MATCHES -> {
                if (knownSeqNoAndTerm == null) {
                    addScriptedIncrement(index, docId, model, bulk, expectedOutcomes);
                } else if (random.nextBoolean()) {
                    bulk.add(
                        new UpdateRequest(index, docId).script(script(INCREMENT_SCRIPT))
                            .setIfSeqNo(knownSeqNoAndTerm.seqNo())
                            .setIfPrimaryTerm(knownSeqNoAndTerm.primaryTerm())
                    );
                    expectedOutcomes.add(
                        ExpectedOutcome.succeeds(DocWriteResponse.Result.UPDATED, "update with matching if_seq_no " + docId)
                    );
                    currentSource.put("counter", counterOf(currentSource) + 1);
                } else {
                    bulk.add(
                        new UpdateRequest(index, docId).script(script(INCREMENT_SCRIPT))
                            .setIfSeqNo(knownSeqNoAndTerm.seqNo() + 1 + random.nextInt(MAX_STALE_SEQ_NO_OFFSET))
                            .setIfPrimaryTerm(knownSeqNoAndTerm.primaryTerm())
                    );
                    expectedOutcomes.add(ExpectedOutcome.fails(RestStatus.CONFLICT, "update with stale if_seq_no " + docId));
                }
            }
        }
    }

    private static void addScriptedIncrement(
        String index,
        String docId,
        SequentialModel model,
        BulkRequest bulk,
        List<ExpectedOutcome> expectedOutcomes
    ) {
        final Map<String, Object> currentSource = model.sourceById.get(docId);
        bulk.add(new UpdateRequest(index, docId).script(script(INCREMENT_SCRIPT)));
        if (currentSource == null) {
            expectedOutcomes.add(ExpectedOutcome.docMissing("increment " + docId));
        } else {
            expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.UPDATED, "increment " + docId));
            currentSource.put("counter", counterOf(currentSource) + 1);
        }
    }

    private static void expectPartialUpdate(
        SequentialModel model,
        String docId,
        Map<String, Object> partialDoc,
        List<ExpectedOutcome> expectedOutcomes,
        String description
    ) {
        final Map<String, Object> currentSource = model.sourceById.get(docId);
        if (currentSource == null) {
            expectedOutcomes.add(ExpectedOutcome.docMissing(description));
            return;
        }
        final Map<String, Object> mergedSource = new HashMap<>(currentSource);
        mergedSource.putAll(partialDoc);
        if (mergedSource.equals(currentSource)) {
            expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.NOOP, description));
        } else {
            expectedOutcomes.add(ExpectedOutcome.succeeds(DocWriteResponse.Result.UPDATED, description));
            model.sourceById.put(docId, mergedSource);
        }
    }

    private void runContendedWriter(
        String index,
        int writer,
        Random random,
        int rounds,
        int hotDocCount,
        AtomicIntegerArray acknowledgedIncrementsPerHotDoc
    ) {
        for (int round = 0; round < rounds; round++) {
            final BulkRequest bulk = new BulkRequest();
            final int itemCount = between(random, MIN_ITEMS_PER_CONTENDED_BULK, MAX_ITEMS_PER_CONTENDED_BULK);
            final ContendedOperation[] operationPerItem = new ContendedOperation[itemCount];
            final int[] hotDocPerItem = new int[itemCount];
            for (int item = 0; item < itemCount; item++) {
                operationPerItem[item] = ContendedOperation.pick(random);
                hotDocPerItem[item] = random.nextInt(hotDocCount);
                switch (operationPerItem[item]) {
                    case INCREMENT_HOT_DOC -> {
                        final int retryOnConflict = random.nextBoolean() ? 0 : 1 + random.nextInt(MAX_RETRY_ON_CONFLICT);
                        bulk.add(
                            new UpdateRequest(index, hotDocId(hotDocPerItem[item])).script(script(INCREMENT_SCRIPT))
                                .retryOnConflict(retryOnConflict)
                        );
                    }
                    case PARTIAL_UPDATE_HOT_DOC -> bulk.add(
                        new UpdateRequest(index, hotDocId(hotDocPerItem[item])).doc(Map.of("v", random.nextInt(3)))
                            .retryOnConflict(random.nextInt(5))
                    );
                    case INDEX_PRIVATE_DOC -> bulk.add(
                        new IndexRequest(index).id(privateDocId(writer, random.nextInt(PRIVATE_DOCS_PER_CONTENDED_WRITER)))
                            .source(randomSource(random))
                    );
                    case UPDATE_MISSING_DOC -> bulk.add(
                        new UpdateRequest(index, "missing-" + random.nextInt(MISSING_DOC_POOL_SIZE)).doc(Map.of("v", 1))
                    );
                }
            }

            final BulkItemResponse[] itemResponses = client().bulk(bulk).actionGet().getItems();
            for (int itemIndex = 0; itemIndex < itemCount; itemIndex++) {
                final BulkItemResponse itemResponse = itemResponses[itemIndex];
                final String itemDescription = "writer "
                    + writer
                    + " round "
                    + round
                    + " item "
                    + itemIndex
                    + " "
                    + operationPerItem[itemIndex];
                switch (operationPerItem[itemIndex]) {
                    case INCREMENT_HOT_DOC -> {
                        if (itemResponse.isFailed()) {
                            assertFailedWithConflict(itemDescription, itemResponse);
                        } else {
                            assertThat(itemDescription, itemResponse.getResponse().getResult(), equalTo(DocWriteResponse.Result.UPDATED));
                            acknowledgedIncrementsPerHotDoc.incrementAndGet(hotDocPerItem[itemIndex]);
                        }
                    }
                    case PARTIAL_UPDATE_HOT_DOC -> {
                        if (itemResponse.isFailed()) {
                            assertFailedWithConflict(itemDescription, itemResponse);
                        } else {
                            final DocWriteResponse.Result result = itemResponse.getResponse().getResult();
                            assertTrue(
                                itemDescription + " " + result,
                                result == DocWriteResponse.Result.UPDATED || result == DocWriteResponse.Result.NOOP
                            );
                        }
                    }
                    case INDEX_PRIVATE_DOC -> assertFalse(
                        itemDescription + ": " + itemResponse.getFailureMessage(),
                        itemResponse.isFailed()
                    );
                    case UPDATE_MISSING_DOC -> {
                        assertTrue(itemDescription, itemResponse.isFailed());
                        assertThat(itemDescription, itemResponse.getFailure().getStatus(), equalTo(RestStatus.NOT_FOUND));
                    }
                }
            }
        }
    }

    private static void assertFailedWithConflict(String itemDescription, BulkItemResponse itemResponse) {
        assertThat(
            itemDescription + ": " + itemResponse.getFailureMessage(),
            itemResponse.getFailure().getStatus(),
            equalTo(RestStatus.CONFLICT)
        );
    }

    private void assertMatchesModel(String index, int writer, SequentialModel model) {
        for (int doc = 0; doc < DOCS_PER_WRITER; doc++) {
            final String docId = ownedDocId(writer, doc);
            final GetResponse getResponse = client().prepareGet(index, docId).get();
            final Map<String, Object> expectedSource = model.sourceById.get(docId);
            if (expectedSource == null) {
                assertFalse(docId + " should not exist but has " + getResponse.getSourceAsString(), getResponse.isExists());
            } else {
                assertTrue(docId + " should exist", getResponse.isExists());
                assertThat(docId, getResponse.getSourceAsMap(), equalTo(expectedSource));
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
        final AtomicReference<Throwable> churnFailure = new AtomicReference<>();
        final Random random = new Random(randomLong());
        final Thread churnThread = new Thread(() -> {
            try {
                while (stop.get() == false) {
                    switch (ChurnAction.pick(random)) {
                        case REFRESH -> indicesAdmin().prepareRefresh(index).get();
                        case FLUSH -> indicesAdmin().prepareFlush(index).get();
                        case FORCE_MERGE -> indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1 + random.nextInt(2)).get();
                        case PAUSE -> safeSleep(random.nextInt(10));
                    }
                }
            } catch (Throwable t) {
                churnFailure.set(t);
            }
        }, "TEST-churn");
        churnThread.start();
        try {
            body.run();
        } finally {
            stop.set(true);
            churnThread.join();
        }
        assertNull("churn thread failed: " + churnFailure.get(), churnFailure.get());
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
        final Set<String> filesReferencedByACommit = new HashSet<>();
        for (IndexCommit commit : DirectoryReader.listCommits(store.directory())) {
            filesReferencedByACommit.addAll(commit.getFileNames());
        }
        for (String file : store.directory().listAll()) {
            if (file.startsWith("_")) {
                assertTrue(
                    "segment file [" + file + "] of " + shard.shardId() + " is held by no commit",
                    filesReferencedByACommit.contains(file)
                );
            }
        }
    }

    private static void assertNoBulkFailures(BulkResponse response) {
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    private static Script script(String name) {
        return new Script(ScriptType.INLINE, MockScriptPlugin.NAME, name, Collections.emptyMap());
    }

    private static String hotDocId(int hotDoc) {
        return "hot-" + hotDoc;
    }

    private static String ownedDocId(int writer, int doc) {
        return "w" + writer + "-" + doc;
    }

    private static String privateDocId(int writer, int doc) {
        return "private-" + writer + "-" + doc;
    }

    private static int counterOf(Map<String, Object> source) {
        return ((Number) source.getOrDefault("counter", 0)).intValue();
    }

    private static int between(Random random, int minInclusive, int maxInclusive) {
        return minInclusive + random.nextInt(maxInclusive - minInclusive + 1);
    }

    private static Map<String, Object> randomSource(Random random) {
        final Map<String, Object> source = new HashMap<>();
        source.put("counter", random.nextInt(5));
        source.put("v", random.nextInt(3));
        if (random.nextBoolean()) {
            source.put("f" + random.nextInt(DYNAMIC_FIELD_POOL_SIZE), random.nextInt(2));
        }
        return source;
    }

    private static Map<String, Object> randomPartialDoc(Random random) {
        final Map<String, Object> partialDoc = new HashMap<>();
        partialDoc.put("v", random.nextInt(3));
        if (random.nextBoolean()) {
            partialDoc.put("f" + random.nextInt(DYNAMIC_FIELD_POOL_SIZE), random.nextInt(2));
        }
        return partialDoc;
    }

    private record SeqNoAndTerm(long seqNo, long primaryTerm) {}

    /** What one writer's documents should look like if every item behaved as expected. */
    private static final class SequentialModel {
        final Map<String, Map<String, Object>> sourceById = new HashMap<>();
        final Map<String, SeqNoAndTerm> seqNoAndTermById = new HashMap<>();
    }

    private record ExpectedOutcome(boolean failed, RestStatus failureStatus, DocWriteResponse.Result result, String description) {
        static ExpectedOutcome succeeds(DocWriteResponse.Result result, String description) {
            return new ExpectedOutcome(false, null, result, description);
        }

        static ExpectedOutcome fails(RestStatus failureStatus, String description) {
            return new ExpectedOutcome(true, failureStatus, null, description);
        }

        static ExpectedOutcome docMissing(String description) {
            return fails(RestStatus.NOT_FOUND, description);
        }
    }
}
