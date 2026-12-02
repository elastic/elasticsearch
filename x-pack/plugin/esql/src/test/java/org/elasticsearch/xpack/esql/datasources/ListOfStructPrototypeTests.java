/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.function.IntFunction;

/**
 * PROTOTYPE, THROWAWAY. Question: does a list-of-struct block built as {@code firstValueIndexes} plus one single-valued sub-block per
 * field (the {@code AbstractDelegatingCompoundBlock} layout) keep elements aligned, tell an empty list from an absent one, hold a null
 * element, and survive a missing field filled per element in the schema adapter? Nothing here implements {@code Block}; it uses real
 * sub-blocks only. Prints the state of every case.
 */
public class ListOfStructPrototypeTests extends ESTestCase {
    private final BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();

    /** Positions are rows. Elements are numbered across all rows; row p owns [first[p], first[p+1]). */
    record Listed(int[] first, BitSet absentList, BooleanBlock present, String[] names, Block[] fields) {
        int positions() {
            return first.length - 1;
        }

        int elements() {
            return first[first.length - 1];
        }

        int count(int p) {
            return first[p + 1] - first[p];
        }
    }

    /** Three-valued ANY over elements. {@code null} result for an absent list, false for an empty one. */
    static Boolean[] any(Listed l, IntFunction<Boolean> element) {
        Boolean[] out = new Boolean[l.positions()];
        for (int p = 0; p < l.positions(); p++) {
            if (l.absentList.get(p)) {
                out[p] = null;
                continue;
            }
            boolean sawTrue = false;
            boolean sawNull = false;
            for (int e = l.first[p]; e < l.first[p + 1]; e++) {
                Boolean r = l.present.getBoolean(e) ? element.apply(e) : null;
                if (r == null) {
                    sawNull = true;
                } else if (r) {
                    sawTrue = true;
                }
            }
            out[p] = sawTrue ? Boolean.TRUE : sawNull ? null : Boolean.FALSE;
        }
        return out;
    }

    static Boolean not(Boolean b) {
        return b == null ? null : b == false;
    }

    static Boolean and(Boolean a, Boolean b) {
        if (Boolean.FALSE.equals(a) || Boolean.FALSE.equals(b)) {
            return false;
        }
        return a == null || b == null ? null : true;
    }

    static String keyword(Block b, int i) {
        BytesRefBlock bb = (BytesRefBlock) b;
        return bb.isNull(i) ? null : bb.getBytesRef(bb.getFirstValueIndex(i), new BytesRef()).utf8ToString();
    }

    static Long number(Block b, int i) {
        LongBlock lb = (LongBlock) b;
        return lb.isNull(i) ? null : lb.getLong(lb.getFirstValueIndex(i));
    }

    /** Row-wise input: null row = absent list, empty list = no elements, null element = absent element. */
    record Elem(String type, Long ttl) {}

    private Listed build(List<List<Elem>> rows) {
        int[] first = new int[rows.size() + 1];
        BitSet absent = new BitSet();
        BooleanBlock.Builder present = blockFactory.newBooleanBlockBuilder(8);
        BytesRefBlock.Builder type = blockFactory.newBytesRefBlockBuilder(8);
        LongBlock.Builder ttl = blockFactory.newLongBlockBuilder(8);
        for (int p = 0; p < rows.size(); p++) {
            List<Elem> row = rows.get(p);
            if (row == null) {
                absent.set(p);
                first[p + 1] = first[p];
                continue;
            }
            for (Elem e : row) {
                present.appendBoolean(e != null);
                if (e == null || e.type == null) {
                    type.appendNull();
                } else {
                    type.appendBytesRef(new BytesRef(e.type));
                }
                if (e == null || e.ttl == null) {
                    ttl.appendNull();
                } else {
                    ttl.appendLong(e.ttl);
                }
            }
            first[p + 1] = first[p] + row.size();
        }
        return new Listed(first, absent, present.build(), new String[] { "type", "ttl" }, new Block[] { type.build(), ttl.build() });
    }

    public void testProbe() {
        List<List<Elem>> rows = new ArrayList<>();
        rows.add(List.of(new Elem("CNAME", 30L), new Elem("A", 300L))); // r1
        rows.add(List.of(new Elem("A", 60L))); // r2
        rows.add(List.of()); // r3 empty
        rows.add(List.of(new Elem("A", 10L), new Elem("CNAME", 300L))); // r4 short TTL belongs to the A record
        rows.add(null); // r5 absent list
        rows.add(Arrays.asList(new Elem("A", 60L), null)); // r6 null element
        rows.add(List.of(new Elem("CNAME", null))); // r7 field absent in element
        Listed l = build(rows);
        StringBuilder out = new StringBuilder("\nLIST-OF-STRUCT PROTOTYPE\n");
        try {
            out.append("layout: positions=").append(l.positions()).append(" elements=").append(l.elements());
            out.append(" first=").append(Arrays.toString(l.first)).append(" absentLists=").append(l.absentList).append('\n');

            IntFunction<Boolean> cnameShort = e -> and(
                keyword(l.fields[0], e) == null ? null : keyword(l.fields[0], e).equals("CNAME"),
                number(l.fields[1], e) == null ? null : number(l.fields[1], e) < 60
            );
            Boolean[] any = any(l, cnameShort);
            out.append("ANY(type==CNAME AND ttl<60):   ").append(Arrays.toString(any)).append('\n');
            Boolean[] notAny = Arrays.stream(any).map(ListOfStructPrototypeTests::not).toArray(Boolean[]::new);
            out.append("NOT ANY(...):                  ").append(Arrays.toString(notAny)).append('\n');

            Boolean[] flattened = new Boolean[l.positions()];
            for (int p = 0; p < l.positions(); p++) {
                boolean cname = false;
                boolean shortTtl = false;
                for (int e = l.first[p]; e < l.first[p + 1]; e++) {
                    cname |= "CNAME".equals(keyword(l.fields[0], e));
                    shortTtl |= number(l.fields[1], e) != null && number(l.fields[1], e) < 60;
                }
                flattened[p] = cname && shortTtl;
            }
            out.append("two column predicates (MV form): ").append(Arrays.toString(flattened)).append('\n');

            int dropped = 0;
            for (int e = 0; e < l.elements(); e++) {
                if (l.present.getBoolean(e) == false) {
                    dropped++;
                }
            }
            out.append("null elements an MV column would drop: ").append(dropped).append('\n');

            Block rowFill = blockFactory.newConstantNullBlock(l.positions());
            Block elementFill = blockFactory.newConstantNullBlock(l.elements());
            out.append("missing field fill: per row (ColumnMapping today) size=").append(rowFill.getPositionCount());
            out.append(" vs elements=").append(l.elements());
            out.append(" -> aligned=").append(rowFill.getPositionCount() == l.elements()).append('\n');
            out.append("                    per element size=").append(elementFill.getPositionCount());
            out.append(" -> aligned=").append(elementFill.getPositionCount() == l.elements()).append('\n');
            Listed missingTtl = new Listed(l.first, l.absentList, l.present, l.names, new Block[] { l.fields[0], elementFill });
            IntFunction<Boolean> ttlOnly = e -> number(missingTtl.fields[1], e) == null ? null : number(missingTtl.fields[1], e) < 60;
            out.append("ANY(ttl<60) with ttl filled per element: ").append(Arrays.toString(any(missingTtl, ttlOnly))).append('\n');
            Releasables.close(rowFill, elementFill);

            assertEquals(Boolean.TRUE, any[0]);
            assertEquals(Boolean.FALSE, any[3]);
            assertTrue("flattened form wrongly matches r4", flattened[3]);
            assertEquals(Boolean.FALSE, any[2]);
            assertNull(any[4]);
            assertEquals(Boolean.TRUE, notAny[2]);
            assertNull(notAny[4]);
        } finally {
            System.out.println(out);
            Releasables.close(l.present, l.fields[0], l.fields[1]);
        }
    }
}
