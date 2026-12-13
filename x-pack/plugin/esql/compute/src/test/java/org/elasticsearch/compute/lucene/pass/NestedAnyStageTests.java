/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.lucene.pass.NestedPassFixture.Child;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * {@link NestedAnyStage} keeps the parents with a child that a child pass keeps. Every test compares it with a brute-force answer
 * over a block-join index, in the layout nested documents have, with deleted blocks, parents without children, missing and
 * multivalued child values, and docs nested a level deeper.
 */
public class NestedAnyStageTests extends ComputeTestCase {
    private enum Kind {
        NATIVE(child -> child.tagged("a"), child -> child.tagged("a")),
        EXPRESSION(Child::expensive, Child::expensiveState),
        BOTH(child -> child.tagged("a") && child.expensive(), null),
        CONSTANT(child -> true, child -> true);

        private final Predicate<Child> matches;
        private final Function<Child, Boolean> state;

        Kind(Predicate<Child> matches, Function<Child, Boolean> state) {
            this.matches = matches;
            this.state = state;
        }

        /** The kinds whose body a negated stage runs whole: a native conjunct would drop children that might have been null. */
        static Kind[] negatable() {
            return new Kind[] { NATIVE, EXPRESSION, CONSTANT };
        }
    }

    private BlockFactory factory;

    @Before
    public void setUpFactory() {
        factory = blockFactory();
    }

    public void testKeepsExactlyTheParentsWithAMatchingChild() throws IOException {
        for (Kind kind : Kind.values()) {
            try (NestedPassFixture index = NestedPassFixture.random(between(30, 150), between(0, 30), between(40, 400))) {
                String path = randomFrom("items", "items.sub");
                assertThat(
                    "kind " + kind + " path " + path,
                    run(index, path, kind, false, between(1, 64), between(1, 200), true),
                    equalTo(index.expected(path, kind.matches, false))
                );
            }
        }
    }

    public void testANegatedStageKeepsTheParentsWhoseChildrenAreAllDefinitelyFalse() throws IOException {
        for (Kind kind : Kind.negatable()) {
            try (NestedPassFixture index = NestedPassFixture.random(between(30, 150), between(0, 30), between(40, 400))) {
                String path = randomFrom("items", "items.sub");
                assertThat(
                    "kind " + kind + " path " + path,
                    run(index, path, kind, true, between(1, 64), between(1, 200), true),
                    equalTo(index.expectedAllFalse(path, kind.state))
                );
            }
        }
    }

    public void testAParentIsTrueNullOrFalseAndOnlyAFalseOneSurvivesANegatedStage() throws IOException {
        long[] none = new long[0];
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(new Child("a", none, new long[] { 5 }), child("a", 1, 1)), false),
            new NestedPassFixture.Block(1, List.of(new Child("a", none, new long[] { 5 }), child("a", 9, 9)), false),
            new NestedPassFixture.Block(2, List.of(child("a", 1, 1), child("a", 2, 2)), false),
            new NestedPassFixture.Block(3, List.of(new Child("a", none, none), new Child("a", none, new long[] { 5 })), false),
            new NestedPassFixture.Block(4, List.of(), false),
            new NestedPassFixture.Block(5, List.of(new Child("a", new long[] { 1, 2 }, new long[] { 5 }), child("a", 1, 1)), false),
            new NestedPassFixture.Block(6, List.of(new Child("a", new long[] { 1, 2 }, new long[] { 5 }), child("a", 9, 9)), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            assertThat(
                run(index, "items", Kind.EXPRESSION, false, 3, 100, true),
                equalTo(new TreeSet<>(List.of(index.rootDocs[1], index.rootDocs[6])))
            );
            assertThat(
                run(index, "items", Kind.EXPRESSION, true, 3, 100, true),
                equalTo(new TreeSet<>(List.of(index.rootDocs[2], index.rootDocs[4])))
            );
        }
    }

    public void testAChildWindowOfOneDocGivesTheSameParents() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(80, 20, 120)) {
            for (Kind kind : Kind.values()) {
                assertThat(
                    run(index, "items", kind, false, 1, between(1, 200), true),
                    equalTo(index.expected("items", kind.matches, false))
                );
            }
        }
    }

    public void testAStageWithNoParentStageStillReturnsOnlyRootDocs() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(80, 20, 120)) {
            assertThat(
                run(index, "items", Kind.BOTH, false, between(1, 64), between(1, 200), false),
                equalTo(index.expected("items", Kind.BOTH.matches, false))
            );
            assertThat(
                run(index, "items", Kind.EXPRESSION, true, between(1, 64), between(1, 200), false),
                equalTo(index.expectedAllFalse("items", Kind.EXPRESSION.state))
            );
        }
    }

    public void testTheNativeAndTheExpressionConjunctHoldOnTheSameChild() throws IOException {
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(child("a", 1, 1), child("b", 9, 9)), false),
            new NestedPassFixture.Block(1, List.of(child("a", 9, 9), child("b", 1, 1)), false),
            new NestedPassFixture.Block(2, List.of(child("b", 1, 1)), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            assertThat(run(index, "items", Kind.BOTH, false, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[1]))));
        }
    }

    public void testParentsWithoutChildrenNeverMatchAndAlwaysPassANegatedStage() throws IOException {
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(), false),
            new NestedPassFixture.Block(1, List.of(child("a", 9, 9)), false),
            new NestedPassFixture.Block(2, List.of(), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            assertThat(run(index, "items", Kind.CONSTANT, false, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[1]))));
            assertThat(
                run(index, "items", Kind.CONSTANT, true, 8, 100, true),
                equalTo(new TreeSet<>(List.of(index.rootDocs[0], index.rootDocs[2])))
            );
        }
    }

    public void testADeletedBlockNeverMatchesAndItsChildrenNeverMatchANeighbour() throws IOException {
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(child("a", 9, 9)), true),
            new NestedPassFixture.Block(1, List.of(child("b", 1, 1)), false),
            new NestedPassFixture.Block(2, List.of(child("a", 9, 9)), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            assertThat(run(index, "items", Kind.BOTH, false, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[2]))));
            assertThat(run(index, "items", Kind.EXPRESSION, true, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[1]))));
        }
    }

    public void testDocsNestedInAChildAreNotChildrenOfTheParent() throws IOException {
        Child withMatchingSub = new Child("b", new long[] { 1 }, new long[] { 1 }, List.of(child("a", 9, 9)));
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(withMatchingSub), false),
            new NestedPassFixture.Block(1, List.of(child("a", 9, 9)), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            assertThat(run(index, "items", Kind.BOTH, false, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[1]))));
            assertThat(run(index, "items.sub", Kind.BOTH, false, 8, 100, true), equalTo(new TreeSet<>(List.of(index.rootDocs[0]))));
        }
    }

    public void testAMatchedParentStopsReadingItsChildren() throws IOException {
        List<Child> allMatch = children(100, true);
        List<Child> noneMatch = children(100, false);
        List<Child> lastMatches = children(100, false);
        lastMatches.set(99, child("a", 9, 9));
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, allMatch, false),
            new NestedPassFixture.Block(1, noneMatch, false),
            new NestedPassFixture.Block(2, lastMatches, false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 10_000)) {
            NestedPassFixture.Columns columns = new NestedPassFixture.Columns(factory);
            TreeSet<Integer> kept = run(index, "items", Kind.EXPRESSION, false, 10, 1000, true, columns);
            assertThat(kept, equalTo(new TreeSet<>(List.of(index.rootDocs[0], index.rootDocs[2]))));
            assertThat(
                "children read of a parent whose first window matched, one that never did, and one whose last child did",
                columns.loaded.size(),
                equalTo(10 + 100 + 100)
            );
        }
    }

    public void testAMatchInTheFirstWindowOfAParentSkipsTheOtherChildrenOfThatParentOnly() throws IOException {
        List<NestedPassFixture.Block> blocks = new ArrayList<>();
        for (int id = 0; id < 20; id++) {
            blocks.add(new NestedPassFixture.Block(id, children(50, true), false));
        }
        try (NestedPassFixture index = new NestedPassFixture(blocks, 10_000)) {
            NestedPassFixture.Columns columns = new NestedPassFixture.Columns(factory);
            TreeSet<Integer> kept = run(index, "items", Kind.EXPRESSION, false, 10, 1000, true, columns);
            assertThat(kept.size(), equalTo(20));
            assertThat(columns.loaded.size(), lessThanOrEqualTo(20 * 10));
            assertThat(columns.loaded.size(), greaterThan(0));
        }
    }

    public void testChildrenOfParentsAnEarlierStageRejectedAreNotReadAndNeverMatch() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(120, 12, 150)) {
            NestedPassFixture.Columns columns = new NestedPassFixture.Columns(factory);
            TreeSet<Integer> expected = index.expected("items", Kind.EXPRESSION.matches, false);
            expected.removeIf(doc -> index.blockOf(doc) % 2 == 1);
            NestedAnyStage nested = stage(index, "items", Kind.EXPRESSION, false, between(1, 64), columns);
            TreeSet<Integer> docs = new TreeSet<>();
            try (SourcePass pass = SourcePass.of(new AndStage(index.evenRoots(), nested))) {
                PassRunner.run(index.reader, pass, between(1, 200), (window, passing) -> {
                    for (int doc : passing.docs()) {
                        docs.add(window.leaf().docBase + doc);
                    }
                });
            }
            assertThat(docs, equalTo(expected));
            for (int loaded : columns.loaded) {
                assertThat("child doc [" + loaded + "] of a rejected parent was read", index.blockOfChild(loaded) % 2, equalTo(0));
            }
        }
    }

    public void testWithoutParentDocsEveryDocIsAParentWithNoChildren() throws IOException {
        List<NestedPassFixture.Block> blocks = List.of(
            new NestedPassFixture.Block(0, List.of(child("a", 9, 9)), false),
            new NestedPassFixture.Block(1, List.of(), false)
        );
        try (NestedPassFixture index = new NestedPassFixture(blocks, 1000)) {
            for (boolean negated : new boolean[] { false, true }) {
                NestedAnyStage nested = new NestedAnyStage(
                    null,
                    leaf -> null,
                    NestedPassFixture.expensive(factory),
                    new NestedPassFixture.Columns(factory),
                    8,
                    negated,
                    () -> {}
                );
                TreeSet<Integer> docs = new TreeSet<>();
                try (SourcePass pass = SourcePass.of(new AndStage(index.rootsOnly(), nested))) {
                    PassRunner.run(index.reader, pass, 100, (window, passing) -> {
                        for (int doc : passing.docs()) {
                            docs.add(window.leaf().docBase + doc);
                        }
                    });
                }
                assertThat(docs, equalTo(negated ? new TreeSet<>(List.of(index.rootDocs[0], index.rootDocs[1])) : new TreeSet<Integer>()));
            }
        }
    }

    public void testNextCandidateIsTheFirstParentWithAChildThatCouldMatch() throws IOException {
        List<NestedPassFixture.Block> blocks = new ArrayList<>();
        for (int id = 0; id < 50; id++) {
            blocks.add(new NestedPassFixture.Block(id, List.of(child("b", 1, 1), child("b", 2, 2)), false));
        }
        blocks.add(new NestedPassFixture.Block(50, List.of(child("b", 1, 1), child("a", 1, 1)), false));
        blocks.add(new NestedPassFixture.Block(51, List.of(child("b", 1, 1)), false));
        try (NestedPassFixture index = new NestedPassFixture(blocks, 10_000)) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            try (NestedAnyStage stage = stage(index, "items", Kind.NATIVE, false, 16, new NestedPassFixture.Columns(factory))) {
                assertThat(stage.nextCandidate(leaf, 0), equalTo(index.rootDocs[50]));
                assertThat(stage.nextCandidate(leaf, index.rootDocs[50]), equalTo(index.rootDocs[50]));
                assertThat(stage.nextCandidate(leaf, index.rootDocs[50] + 1), equalTo(DocIdSetIterator.NO_MORE_DOCS));
            }
        }
    }

    public void testNextCandidateIsNeverAfterTheFirstParentThatIsKept() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(120, 12, 150)) {
            TreeSet<Integer> kept = index.expected("items", Kind.NATIVE.matches, false);
            for (LeafReaderContext leaf : index.reader.leaves()) {
                try (
                    NestedAnyStage stage = stage(index, "items", Kind.NATIVE, false, between(1, 32), new NestedPassFixture.Columns(factory))
                ) {
                    for (int from = 0; from < leaf.reader().maxDoc(); from += between(1, 7)) {
                        int candidate = stage.nextCandidate(leaf, from);
                        Integer firstKept = kept.ceiling(leaf.docBase + from);
                        assertThat(candidate, greaterThan(from - 1));
                        if (firstKept != null && firstKept < leaf.docBase + leaf.reader().maxDoc()) {
                            assertThat("from " + from, candidate, lessThanOrEqualTo(firstKept - leaf.docBase));
                        }
                    }
                }
            }
        }
    }

    public void testANegatedStageCannotSkipAnyParent() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(40, 8, 100)) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            try (NestedAnyStage stage = stage(index, "items", Kind.NATIVE, true, 16, new NestedPassFixture.Columns(factory))) {
                assertThat(stage.nextCandidate(leaf, 5), equalTo(5));
            }
        }
    }

    public void testAColumnLoadedBeforeTheStageIsRemappedToTheParentsThatRemain() throws IOException {
        try (NestedPassFixture index = NestedPassFixture.random(80, 10, 10_000)) {
            LeafReaderContext leaf = index.reader.leaves().get(0);
            NestedPassFixture.Columns parentColumns = new NestedPassFixture.Columns(factory);
            try (
                Batch batch = new Batch(leaf.reader().maxDoc(), parentColumns);
                NestedAnyStage stage = stage(index, "items", Kind.BOTH, false, 16, new NestedPassFixture.Columns(factory))
            ) {
                batch.reset(new DocWindow(leaf, 0, leaf.reader().maxDoc()), leaf.reader().getLiveDocs());
                new AndStage(index.rootsOnly()).run(batch);
                try (LongBlock before = (LongBlock) batch.column("pid")) {
                    assertThat(before.getPositionCount(), equalTo(batch.selection().count()));
                }
                stage.run(batch);
                List<Long> expected = new ArrayList<>();
                for (int doc : index.expected("items", Kind.BOTH.matches, false)) {
                    expected.add((long) pid(index, doc));
                }
                List<Long> actual = new ArrayList<>();
                try (LongBlock after = (LongBlock) batch.column("pid")) {
                    for (int p = 0; p < after.getPositionCount(); p++) {
                        actual.add(after.getLong(after.getFirstValueIndex(p)));
                    }
                }
                assertThat(actual, equalTo(expected));
            }
        }
    }

    private static int pid(NestedPassFixture index, int rootDoc) {
        for (int id = 0; id < index.rootDocs.length; id++) {
            if (index.rootDocs[id] == rootDoc) {
                return id;
            }
        }
        throw new AssertionError("no block has root doc [" + rootDoc + "]");
    }

    private static Child child(String tag, long x, long y) {
        return new Child(tag, new long[] { x }, new long[] { y });
    }

    private static List<Child> children(int count, boolean matching) {
        List<Child> children = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            children.add(matching ? child("a", 9, 9) : child("b", 1, 1));
        }
        return children;
    }

    private NestedAnyStage stage(NestedPassFixture index, String path, Kind kind, boolean negated, int childWindow, DocColumns columns)
        throws IOException {
        if (negated && kind == Kind.BOTH) {
            throw new IllegalArgumentException("a negated stage runs its whole body, never a native conjunct with a residual");
        }
        PassStage childStage = switch (kind) {
            case NATIVE -> index.tag("a");
            case EXPRESSION -> negated ? NestedPassFixture.expensiveKeepingUnknown(factory) : NestedPassFixture.expensive(factory);
            case BOTH -> NestedPassFixture.both(factory, index.tag("a"));
            case CONSTANT -> null;
        };
        return new NestedAnyStage(index.roots, index.children(path), childStage, columns, childWindow, negated, () -> {});
    }

    private TreeSet<Integer> run(
        NestedPassFixture index,
        String path,
        Kind kind,
        boolean negated,
        int childWindow,
        int parentWindow,
        boolean withParentStage
    ) throws IOException {
        return run(index, path, kind, negated, childWindow, parentWindow, withParentStage, new NestedPassFixture.Columns(factory));
    }

    private TreeSet<Integer> run(
        NestedPassFixture index,
        String path,
        Kind kind,
        boolean negated,
        int childWindow,
        int parentWindow,
        boolean withParentStage,
        NestedPassFixture.Columns columns
    ) throws IOException {
        NestedAnyStage nested = stage(index, path, kind, negated, childWindow, columns);
        PassStage root = withParentStage ? new AndStage(index.rootsOnly(), nested) : nested;
        TreeSet<Integer> docs = new TreeSet<>();
        try (SourcePass pass = SourcePass.of(root)) {
            PassRunner.run(index.reader, pass, parentWindow, (window, passing) -> {
                for (int doc : passing.docs()) {
                    assertThat("doc [" + doc + "] is a nested child", index.isRoot(window.leaf(), doc), equalTo(true));
                    docs.add(window.leaf().docBase + doc);
                }
            });
        }
        return docs;
    }
}
