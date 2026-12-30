/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * Ordered comparisons of two {@code int} operands are emitted as {@code i2l, i2l, lcmp} so that HotSpot C2 builds a {@code CmpL} rather
 * than a {@code CmpI}; see {@code visitComparison} in {@code DefaultIRTreeToASMBytesPhase}.
 */
public class IntComparisonWideningTests extends ScriptTestCase {

    private static final String[] OPERATORS = { "<", "<=", ">", ">=" };

    public void testOrderedIntComparisonsAreWidened() {
        for (String op : OPERATORS) {
            String asm = Debugger.toString("int a = params.a; int b = params.b; return a " + op + " b;");
            assertThat(asm, containsString("I2L"));
            assertThat(asm, containsString("LCMP"));
            assertThat(asm, not(containsString("IF_ICMP")));
        }
    }

    public void testEqualityIsNotWidened() {
        for (String op : new String[] { "==", "!=" }) {
            String asm = Debugger.toString("int a = params.a; int b = params.b; return a " + op + " b;");
            assertThat(asm, not(containsString("LCMP")));
            assertThat(asm, containsString("IF_ICMP"));
        }
    }

    public void testWideningAppliesToIfAndConditional() {
        String asm = Debugger.toString("int p = params.a; int q = params.b; int x = p - q; if (p < q) { x = x + p; } return x;");
        assertThat(asm, containsString("LCMP"));
        assertThat(asm, not(containsString("IF_ICMP")));
        asm = Debugger.toString("int a = params.a; int b = params.b; return a < b ? a : b;");
        assertThat(asm, containsString("LCMP"));
        assertThat(asm, not(containsString("IF_ICMP")));
    }

    public void testLongAndDoubleComparisonsUnchanged() {
        assertThat(Debugger.toString("long a = params.a; long b = params.b; return a < b;"), not(containsString("I2L")));
        assertThat(Debugger.toString("double a = params.a; double b = params.b; return a < b;"), not(containsString("I2L")));
    }

    public void testSemanticsIncludingExtremes() {
        int[] values = { Integer.MIN_VALUE, Integer.MIN_VALUE + 1, -3, -1, 0, 1, 3, Integer.MAX_VALUE - 1, Integer.MAX_VALUE };
        for (int a : values) {
            for (int b : values) {
                Map<String, Object> params = Map.of("a", a, "b", b);
                assertEquals(a < b, exec("int a = params.a; int b = params.b; return a < b;", params, true));
                assertEquals(a <= b, exec("int a = params.a; int b = params.b; return a <= b;", params, true));
                assertEquals(a > b, exec("int a = params.a; int b = params.b; return a > b;", params, true));
                assertEquals(a >= b, exec("int a = params.a; int b = params.b; return a >= b;", params, true));
                assertEquals(a == b, exec("int a = params.a; int b = params.b; return a == b;", params, true));
                assertEquals(a != b, exec("int a = params.a; int b = params.b; return a != b;", params, true));
            }
        }
    }

    public void testMixedNarrowTypesStillCompareCorrectly() {
        assertEquals(true, exec("byte a = (byte)-5; short b = (short)7; char c = (char)9; return a < b && b < c && c > a;"));
        assertEquals(false, exec("short a = (short)7; int b = -7; return a < b;"));
    }

    /**
     * Regression test for a HotSpot C2 bug on x86_64 that gives a wrong result for a conditional add guarded by an int comparison once
     * the method is JIT compiled. The expected value is computed with long arithmetic so the check itself can't be affected.
     */
    public void testConditionalAddAfterWarmup() {
        String script = """
            int f(int p, int q) {
                int x = p - q;
                if (p < q) { x = x + p; }
                return (x + 3) * 2;
            }
            int sum = 0;
            for (int i = 0; i < 400000; i++) {
                sum += f(i & 3, (i >> 2) & 3);
            }
            for (int p = 0; p < 4; p++) {
                for (int q = 0; q < 4; q++) {
                    sum += f(p, q) * (p * 4 + q + 1);
                }
            }
            return sum;
            """;
        long expected = 0;
        for (int i = 0; i < 400000; i++) {
            expected += f(i & 3, (i >> 2) & 3);
        }
        for (int p = 0; p < 4; p++) {
            for (int q = 0; q < 4; q++) {
                expected += (long) f(p, q) * (p * 4 + q + 1);
            }
        }
        assertEquals((int) expected, exec(script, Map.of(), Map.of("max_loop_counter", "2000000"), true));
    }

    private static int f(int p, int q) {
        long x = (long) p - q;
        if ((long) p < (long) q) {
            x = x + p;
        }
        return (int) ((x + 3) * 2);
    }
}
