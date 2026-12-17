/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.PushdownResult;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;

/**
 * The rows a pushed {@code NESTED_ANY} keeps against the rows the engine keeps for the same elements. The reader answers an
 * element with one bit, so this pins down where that is the same answer as the three-valued reduction
 * {@code NestedPredicateEvaluator} makes over the children of an index: a {@code WHERE} drops a row the reduction calls
 * {@code null} just as it drops one it calls {@code false}, so the two agree for a predicate that is not negated. They do not
 * agree under a negation, which is why only a predicate that is never {@code null} is taken negated - none of the LIKE family
 * is - and the rest is refused.
 */
public class ParquetNestedAnyTruthTableTests extends ListReadTestCase {

    private static final String SCHEMA = """
        message m {
          optional int64 id;
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary name (STRING);
                optional binary tag (STRING);
              }
            }
          }
        }
        """;

    private static final Attribute NAME = new ReferenceAttribute(Source.EMPTY, "items.name", DataType.KEYWORD);
    private static final Attribute TAG = new ReferenceAttribute(Source.EMPTY, "items.tag", DataType.KEYWORD);
    private static final Attribute TTL = new ReferenceAttribute(Source.EMPTY, "items.ttl", DataType.LONG);

    /** One row per case of the table, so the reader's answer and the engine's are compared on the same file. */
    private record Case(String name, List<Boolean> elements) {}

    /**
     * {@code true} where the element matches, {@code false} where it does not and {@code null} where the body reads a null, which
     * is a null element field, a null element, or no field at all.
     */
    private static final List<Case> TABLE = List.of(
        new Case("one matching element", List.of(true)),
        new Case("one element that does not match", List.of(false)),
        new Case("one element whose field is null", Arrays.asList((Boolean) null)),
        new Case("a match beside an unknown", Arrays.asList(true, null)),
        new Case("a miss beside an unknown", Arrays.asList(false, null)),
        new Case("a match beside a miss", List.of(false, true)),
        new Case("two misses", List.of(false, false)),
        new Case("an empty list", List.of()),
        new Case("a null list", (List<Boolean>) null)
    );

    public void testTheReaderKeepsTheRowsTheEngineKeeps() throws IOException {
        byte[] data = file();

        assertThat(read(data, pushed(startsWith(NAME, "a"), NAME), NO_LIMIT), equalTo(keptByTheEngine()));
    }

    /** The table as the engine answers it, to read beside the one above. */
    public void testTheEngineAnswersEachCase() {
        assertThat(reduce(TABLE.get(0).elements()), equalTo(Boolean.TRUE));
        assertThat(reduce(TABLE.get(1).elements()), equalTo(Boolean.FALSE));
        assertNull(reduce(TABLE.get(2).elements()));
        assertThat(reduce(TABLE.get(3).elements()), equalTo(Boolean.TRUE));
        assertNull(reduce(TABLE.get(4).elements()));
        assertThat(reduce(TABLE.get(5).elements()), equalTo(Boolean.TRUE));
        assertThat(reduce(TABLE.get(6).elements()), equalTo(Boolean.FALSE));
        assertThat(reduce(TABLE.get(7).elements()), equalTo(Boolean.FALSE));
        assertThat(reduce(TABLE.get(8).elements()), equalTo(Boolean.FALSE));
    }

    /** A conjunction has to hold on one element, which is the engine's reduction of the body of that element. */
    public void testTheReaderKeepsTheRowsTheEngineKeepsForAConjunction() throws IOException {
        byte[] data = file(
            row(0, element("ada", "pin")),
            row(1, element("ada", "tin"), element("bob", "pin")),
            row(2, element("ada", "pin"), element("bob", "tin"))
        );

        Expression both = new And(Source.EMPTY, startsWith(NAME, "a"), startsWith(TAG, "p"));
        assertThat(read(data, pushed(both, NAME, TAG), NO_LIMIT), equalTo(List.of(0L, 2L)));
    }

    /** The LIKE family is the only body the source answers whole, so it is the only one taken out of the {@code FilterExec}. */
    public void testOnlyTheLikeFamilyIsAnswered() {
        ParquetFilterPushdownSupport pushdown = new ParquetFilterPushdownSupport();

        assertThat(pushdown.canPush(predicate(startsWith(NAME, "a"), NAME)), equalTo(Pushability.YES));
        assertThat(
            pushdown.canPush(predicate(new And(Source.EMPTY, startsWith(NAME, "a"), startsWith(TAG, "p")), NAME, TAG)),
            equalTo(Pushability.YES)
        );
        assertThat(pushdown.canPush(predicate(lessThan(TTL, 60), TTL)), equalTo(Pushability.RECHECK));
        assertThat(
            pushdown.canPush(predicate(new And(Source.EMPTY, startsWith(NAME, "a"), lessThan(TTL, 60)), NAME, TTL)),
            equalTo(Pushability.RECHECK)
        );
    }

    /**
     * A negated predicate keeps the rows with no matching element and no unknown one, which the reader cannot tell apart, so it
     * is taken only where the body is never null. No body of the LIKE family is.
     */
    public void testANegatedLikeIsNotAnswered() {
        ParquetFilterPushdownSupport pushdown = new ParquetFilterPushdownSupport();

        assertThat(pushdown.canPush(new Not(Source.EMPTY, predicate(startsWith(NAME, "a"), NAME))), equalTo(Pushability.RECHECK));
    }

    // ---- helpers ----

    private static final int NO_LIMIT = -1;

    /** The ids of the rows a {@code WHERE} keeps, which are the rows the reduction calls {@code true}. */
    private static List<Long> keptByTheEngine() {
        List<Long> kept = new ArrayList<>();
        for (int id = 0; id < TABLE.size(); id++) {
            if (Boolean.TRUE.equals(reduce(TABLE.get(id).elements()))) {
                kept.add((long) id);
            }
        }
        return kept;
    }

    /**
     * The reduction {@code NestedPredicateEvaluator} makes: {@code true} when an element is, else {@code null} when one is
     * unknown, else {@code false}, which a row without elements is too.
     */
    private static Boolean reduce(List<Boolean> elements) {
        if (elements == null) {
            return Boolean.FALSE;
        }
        boolean unknown = false;
        for (Boolean element : elements) {
            if (Boolean.TRUE.equals(element)) {
                return Boolean.TRUE;
            }
            unknown |= element == null;
        }
        return unknown ? null : Boolean.FALSE;
    }

    private List<Long> read(byte[] data, ParquetPushedExpressions filter, int limit) throws IOException {
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(filter);
        FormatReadContext context = FormatReadContext.of(List.of("id"), between(1, 16));
        if (limit != NO_LIMIT) {
            context = context.withRowLimit(limit);
        }
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(ExpansionPlanTests.storageObject(data), context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        ids.add(block.getLong(block.getFirstValueIndex(position)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private static ParquetPushedExpressions pushed(Expression body, Attribute... inputs) {
        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate(body, inputs)));
        ParquetPushedExpressions filter = (ParquetPushedExpressions) result.pushedFilter();
        assertNotNull("the pushdown must take the predicate", filter);
        assertThat("the predicate must leave the FilterExec", result.remainder(), equalTo(List.of()));
        return filter;
    }

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> paths = Arrays.stream(inputs).map(input -> input.name().substring("items.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "items", body, List.of(inputs), paths, null, TEST_CFG);
    }

    private static Expression startsWith(Attribute field, String prefix) {
        return new StartsWith(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(prefix), DataType.KEYWORD));
    }

    private static Expression lessThan(Attribute field, long bound) {
        return new LessThan(Source.EMPTY, field, new Literal(Source.EMPTY, bound, DataType.LONG));
    }

    /**
     * The file of {@link #TABLE}: {@code "ada"} matches the prefix, {@code "bob"} does not, and a null element writes an element
     * with no name. A row with no list at all writes no {@code items} group; a row with an empty one writes the group with no
     * entry.
     */
    private byte[] file() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> groups = new ArrayList<>(TABLE.size());
        for (int id = 0; id < TABLE.size(); id++) {
            List<Boolean> elements = TABLE.get(id).elements();
            Group group = factory.newGroup().append("id", (long) id);
            if (elements != null) {
                Group items = group.addGroup("items");
                for (Boolean matches : elements) {
                    Group entry = items.addGroup(0);
                    Group fields = entry.addGroup("element");
                    if (matches != null) {
                        append(fields, "name", matches ? "ada" : "bob");
                    }
                    append(fields, "tag", "p");
                }
            }
            groups.add(group);
        }
        return write(schema, randomFrom(WriterVersion.values()), randomBoolean(), randomFrom(64, 512, 1 << 20), 1 << 20, groups);
    }

    private static List<Object> row(long id, Object... elements) {
        List<Object> row = new ArrayList<>(elements.length + 1);
        row.add(id);
        row.addAll(Arrays.asList(elements));
        return row;
    }

    private static Map<String, Object> element(String name, String tag) {
        Map<String, Object> element = new HashMap<>();
        if (name != null) {
            element.put("name", name);
        }
        if (tag != null) {
            element.put("tag", tag);
        }
        return element;
    }

    /** A row with no elements at all writes no list, and one with an empty list writes the group with no entry. */
    private static byte[] file(Object... rows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> groups = new ArrayList<>(rows.length);
        for (Object row : rows) {
            List<?> values = (List<?>) row;
            Group group = factory.newGroup().append("id", (Long) values.get(0));
            if (values.size() > 1) {
                Group items = group.addGroup("items");
                for (Object element : values.subList(1, values.size())) {
                    Group entry = items.addGroup(0);
                    if (element != null) {
                        Group fields = entry.addGroup("element");
                        ((Map<?, ?>) element).forEach((name, value) -> append(fields, (String) name, value));
                    }
                }
            }
            groups.add(group);
        }
        return write(schema, randomFrom(WriterVersion.values()), randomBoolean(), randomFrom(64, 512, 1 << 20), 1 << 20, groups);
    }
}
