/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.store;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NoReuseHint;
import org.apache.lucene.store.ReadAdvice;
import org.apache.lucene.util.Constants;
import org.elasticsearch.index.codec.vectors.VectorReadHintsTests;
import org.elasticsearch.index.codec.vectors.VectorReadHintsTests.Case;
import org.elasticsearch.index.codec.vectors.VectorReadHintsTests.Open;
import org.elasticsearch.index.mapper.MapperServiceTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/** The hints each vectors file is opened and written with, and the advice the directory derives for search. */
public class VectorReadAdviceTests extends MapperServiceTestCase {

    private static final VectorFieldHint FIELD = new VectorFieldHint("field");

    private static final Optional<ReadAdvice> UNADVISED = Optional.of(Constants.DEFAULT_READADVICE);

    private final Case each;

    public VectorReadAdviceTests(Case each) {
        this.each = each;
    }

    @ParametersFactory(argumentFormatting = "%s")
    public static Iterable<Object[]> parameters() {
        return VectorReadHintsTests.parameters();
    }

    public void testOnlyRawVectorsKeptToRescoreAreAdvisedForSearch() throws IOException {
        var advice = FsDirectoryFactory.getReadAdviceFunc();
        for (Open open : VectorReadHintsTests.searchOpens(each.codec(this))) {
            if (open.isVectorData() == false) {
                continue;
            }
            Optional<ReadAdvice> expected = open.isRawVectors() && each.rescoresFromRaw() ? Optional.of(ReadAdvice.RANDOM) : UNADVISED;
            assertThat(open.toString(), advice.apply(open.name(), open.context()), equalTo(expected));
        }
    }

    /** A merge opens the source raw vectors again only when searches read them at random without reuse. */
    public void testAMergeSaysHowItReadsAndWritesEachFile() throws IOException {
        assumeTrue("nothing reads the raw vectors at random", each.walkedByGraph() || each.rescoresFromRaw());
        assumeTrue("a merge opens the raw vectors again only when their mapping is advised", MMapDirectory.supportsMadvise());
        List<String> failures = new ArrayList<>();
        merge(true, (sourceFiles, opens, creates, flushCreates) -> checkMerge(each, sourceFiles, opens, creates, flushCreates, failures));
        assertThat(failures, empty());
    }

    /**
     * A merge of segments no search has opened opens their readers itself. Lucene hands those readers to the searches that
     * follow, so their own files are opened for searches, and the merge streams the raw vectors through opens of its own.
     */
    public void testAMergeOfSegmentsNoSearchOpened() throws IOException {
        assumeTrue("nothing reads the raw vectors at random", each.walkedByGraph() || each.rescoresFromRaw());
        assumeTrue("a merge opens the raw vectors again only when their mapping is advised", MMapDirectory.supportsMadvise());
        List<String> failures = new ArrayList<>();
        merge(false, (sourceFiles, opens, creates, flushCreates) -> {
            checkMerge(each, sourceFiles, opens, creates, flushCreates, failures);
            for (Open open : opens) {
                if (open.isRawVectors()
                    && sourceFiles.contains(open.name())
                    && open.context().context() == IOContext.Context.MERGE
                    && open.context().hints().contains(DataAccessHint.SEQUENTIAL) == false) {
                    failures.add(each + ": the reader of " + open.name() + " was opened for the merge: " + open.context());
                }
            }
        });
        assertThat(failures, empty());
    }

    /** What a merge of two segments opened and created, after the flushes. */
    private interface MergeCheck {
        void check(Set<String> sourceFiles, List<Open> opens, List<Open> creates, List<Open> flushCreates);
    }

    /**
     * Writes two segments and merges them, either after a search opened them, so the merge reads through the readers
     * searches use, or with no search, so the merge opens their readers itself.
     */
    private void merge(boolean searched, MergeCheck check) throws IOException {
        List<Open> opens = new CopyOnWriteArrayList<>();
        List<Open> creates = new CopyOnWriteArrayList<>();
        List<Open> flushCreates = new ArrayList<>();
        Set<String> sourceFiles = new HashSet<>();
        try (Directory dir = new RecordingDirectory(HybridDirectoryVectorMergeTests.shardMmap(createTempDir()), opens, creates)) {
            IndexWriterConfig iwc = new IndexWriterConfig().setCodec(each.codec(this)).setUseCompoundFile(false);
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                indexTwoSegments(writer);
                if (searched) {
                    try (DirectoryReader reader = DirectoryReader.open(writer)) {
                        for (LeafReaderContext leaf : reader.leaves()) {
                            sourceFiles.addAll(((SegmentReader) leaf.reader()).getSegmentInfo().files());
                        }
                        flushCreates.addAll(creates);
                        opens.clear();
                        creates.clear();
                        writer.forceMerge(1);
                    }
                } else {
                    writer.commit();
                    for (SegmentCommitInfo info : SegmentInfos.readLatestCommit(dir)) {
                        sourceFiles.addAll(info.files());
                    }
                    flushCreates.addAll(creates);
                    opens.clear();
                    creates.clear();
                    writer.forceMerge(1);
                }
            }
        }
        check.check(sourceFiles, opens, creates, flushCreates);
    }

    /** Searches scan the raw vectors of a flat field, so a merge reads them through their mapping, and writes them streamed. */
    public void testAFlatMergeStreamsItsRawVectors() throws IOException {
        assertAFlatMergeStreamsItsRawVectors(true);
    }

    public void testAFlatMergeOfSegmentsNoSearchOpenedStreamsItsRawVectors() throws IOException {
        assertAFlatMergeStreamsItsRawVectors(false);
    }

    private void assertAFlatMergeStreamsItsRawVectors(boolean searched) throws IOException {
        assumeTrue("a flat field", each.walkedByGraph() == false && each.rescoresFromRaw() == false);
        merge(searched, (sourceFiles, opens, creates, flushCreates) -> {
            List<String> sourceRaw = sourceFiles.stream().filter(name -> name.endsWith(".vec")).sorted().toList();
            assertThat(sourceRaw.size(), equalTo(2));
            for (String raw : sourceRaw) {
                assertFalse(
                    "the merge reads " + raw + " through its mapping: " + opens,
                    opens.stream().anyMatch(o -> o.name().equals(raw) && streamsTheField(o.context()))
                );
            }
            List<Open> merged = creates.stream().filter(Open::isRawVectors).toList();
            assertThat(merged.size(), equalTo(1));
            assertTrue("the merged raw vectors are streamed: " + merged, streamsTheField(merged.get(0).context()));
            assertThat(merged.get(0).context().hints().contains(NoReuseHint.INSTANCE), equalTo(false));
        });
    }

    private static boolean streamsTheField(IOContext context) {
        return context.context() == IOContext.Context.MERGE
            && context.hints().contains(DataAccessHint.SEQUENTIAL)
            && context.hints().contains(FIELD);
    }

    private static void checkMerge(
        Case each,
        Set<String> sourceFiles,
        List<Open> opens,
        List<Open> creates,
        List<Open> flushCreates,
        List<String> failures
    ) {
        boolean noReuse = each.rescoresFromRaw();

        List<String> sourceRaw = sourceFiles.stream().filter(name -> name.endsWith(".vec")).sorted().toList();
        if (sourceRaw.size() != 2) {
            failures.add(each + ": expected two source raw vectors files in " + sourceFiles);
        }
        for (String raw : sourceRaw) {
            List<Open> streams = opens.stream()
                .filter(o -> o.name().equals(raw) && o.context().context() == IOContext.Context.MERGE)
                .filter(o -> o.context().hints().contains(DataAccessHint.SEQUENTIAL))
                .toList();
            if (streams.isEmpty() == noReuse) {
                failures.add(each + (noReuse ? ": the merge never mapped " : ": the merge mapped ") + raw + " again: " + streams);
            }
            for (Open stream : streams) {
                if (stream.context().hints().contains(NoReuseHint.INSTANCE) != noReuse) {
                    failures.add(each + ": the merge mapping of " + raw + " says " + stream.context().hints());
                }
                if (stream.context().hints().contains(FIELD) == false) {
                    failures.add(each + ": the merge mapping of " + raw + " does not say which field it holds");
                }
            }
        }

        // a graph build reads the merged vectors back at random, saying what the format says about reuse
        for (Open open : opens) {
            if (open.isRawVectors()
                && sourceFiles.contains(open.name()) == false
                && open.context().hints().contains(DataAccessHint.RANDOM)
                && open.context().hints().contains(NoReuseHint.INSTANCE) != noReuse) {
                failures.add(each + ": the merge read back " + open.name() + " with " + open.context().hints());
            }
        }

        // the raw vectors written say what they are read with
        List<Open> written = new ArrayList<>(flushCreates);
        written.addAll(creates);
        for (Open created : written) {
            if (created.isRawVectors() == false || each.name().startsWith("ES816")) {
                // segments of ES816 are only read: the test writes them with a writer of its own
                continue;
            }
            var hints = created.context().hints();
            boolean streamed = hints.contains(NoReuseHint.INSTANCE) && hints.contains(DataAccessHint.SEQUENTIAL);
            // a flush creates its writers before it knows the field infos, so only a merge can say the field
            if (noReuse && created.context().context() == IOContext.Context.MERGE && hints.contains(FIELD) == false) {
                failures.add(each + ": " + created.name() + " does not say which field it holds");
            }
            if (streamed != noReuse || hints.contains(NoReuseHint.INSTANCE) != noReuse) {
                failures.add(each + ": " + created.name() + " was written with " + hints);
            }
        }

        // a disk BBQ merge writes and reads back temp files: only its copy of the raw vectors is not reused
        for (Open open : opens) {
            checkTempFile(each, open, false, failures);
        }
        for (Open created : creates) {
            checkTempFile(each, created, true, failures);
        }
        Set<DataAccessHint> rawCopyReads = new HashSet<>();
        for (Open open : opens) {
            if (open.name().contains("_ivfvec_")) {
                open.context().hints(DataAccessHint.class).forEach(rawCopyReads::add);
            }
        }
        // ASH posting lists read the copy cluster by cluster
        Set<DataAccessHint> expectedCopyReads = each.name().contains("ASH")
            ? Set.of(DataAccessHint.SEQUENTIAL, DataAccessHint.RANDOM)
            : Set.of(DataAccessHint.SEQUENTIAL);
        if (opens.stream().anyMatch(o -> o.name().contains("_ivfvec_")) && rawCopyReads.equals(expectedCopyReads) == false) {
            failures.add(each + ": the merge read its copy of the raw vectors with " + rawCopyReads + ", not " + expectedCopyReads);
        }
    }

    private static void checkTempFile(Case each, Open open, boolean created, List<String> failures) {
        if (isVectorTempFile(open.name()) == false) {
            return;
        }
        var hints = open.context().hints();
        if (open.context().context() != IOContext.Context.MERGE) {
            failures.add(each + ": the merge used " + open.name() + " without its merge context");
        }
        if (hints.contains(NoReuseHint.INSTANCE) != open.name().contains("_ivfvec_")) {
            failures.add(each + ": " + open.name() + " says " + hints);
        }
        if (open.name().contains("_ivfvec_") && hints.contains(FIELD) == false) {
            failures.add(each + ": " + open.name() + " does not say which field it holds");
        }
        if (created ? hints.contains(DataAccessHint.SEQUENTIAL) == false : open.context().hints(DataAccessHint.class).findAny().isEmpty()) {
            failures.add(each + ": " + open.name() + " does not say how it is " + (created ? "written" : "read") + ": " + hints);
        }
    }

    /** The temp files a disk BBQ merge writes and reads back. */
    private static boolean isVectorTempFile(String name) {
        return name.endsWith(".tmp")
            && (name.contains("_ivfvec_") || name.contains("_ivfdoc_") || name.contains("_civf_") || name.contains("_qvec_"));
    }

    private static void indexTwoSegments(IndexWriter writer) throws IOException {
        for (int segment = 0; segment < 2; segment++) {
            for (int i = 0; i < 256; i++) {
                Document doc = new Document();
                doc.add(new KnnFloatVectorField("field", VectorReadHintsTests.randomVector(), VectorSimilarityFunction.EUCLIDEAN));
                writer.addDocument(doc);
            }
            writer.flush();
        }
    }

    /** Records every open and created file, in order; inputs are returned unwrapped so native scorers read the mapping. */
    private static class RecordingDirectory extends FilterDirectory {
        private final List<Open> opens;
        private final List<Open> creates;

        RecordingDirectory(Directory in, List<Open> opens, List<Open> creates) {
            super(in);
            this.opens = opens;
            this.creates = creates;
        }

        @Override
        public IndexOutput createOutput(String name, IOContext context) throws IOException {
            creates.add(new Open(name, context));
            return super.createOutput(name, context);
        }

        @Override
        public IndexOutput createTempOutput(String prefix, String suffix, IOContext context) throws IOException {
            IndexOutput output = super.createTempOutput(prefix, suffix, context);
            creates.add(new Open(output.getName(), context));
            return output;
        }

        @Override
        public IndexInput openInput(String name, IOContext context) throws IOException {
            opens.add(new Open(name, context));
            return super.openInput(name, context);
        }
    }
}
