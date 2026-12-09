/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;

/** tests for throw/try/catch in painless */
public class TryCatchTests extends ScriptTestCase {

    /** throws an exception */
    public void testThrow() {
        RuntimeException exception = expectScriptThrows(RuntimeException.class, () -> { exec("throw new RuntimeException('test')"); });
        assertEquals("test", exception.getMessage());
    }

    /** catches the exact exception */
    public void testCatch() {
        assertEquals(
            1,
            exec(
                "try { if (params.param == 'true') throw new RuntimeException('test'); } "
                    + "catch (RuntimeException e) { return 1; } return 2;",
                Collections.singletonMap("param", "true"),
                true
            )
        );
    }

    /** catches superclass of the exception */
    public void testCatchSuperclass() {
        assertEquals(
            1,
            exec(
                "try { if (params.param == 'true') throw new RuntimeException('test'); } " + "catch (Exception e) { return 1; } return 2;",
                Collections.singletonMap("param", "true"),
                true
            )
        );
    }

    /** tries to catch a different type of exception */
    public void testNoCatch() {
        RuntimeException exception = expectScriptThrows(RuntimeException.class, () -> {
            exec(
                "try { if (params.param == 'true') throw new RuntimeException('test'); } "
                    + "catch (ArithmeticException e) { return 1; } return 2;",
                Collections.singletonMap("param", "true"),
                true
            );
        });
        assertEquals("test", exception.getMessage());
    }

    public void testNoCatchBlock() {
        assertEquals(0, exec("try { return Integer.parseInt('f') } catch (NumberFormatException nfe) {} return 0;"));

        assertEquals(
            0,
            exec("try { return Integer.parseInt('f') } " + "catch (NumberFormatException nfe) {}" + "catch (Exception e) {}" + " return 0;")
        );

        assertEquals(
            0,
            exec(
                "try { throw new IllegalArgumentException('test') } "
                    + "catch (NumberFormatException nfe) {}"
                    + "catch (Exception e) {}"
                    + " return 0;"
            )
        );

        assertEquals(
            0,
            exec(
                "try { throw new IllegalArgumentException('test') } "
                    + "catch (NumberFormatException nfe) {}"
                    + "catch (IllegalArgumentException iae) {}"
                    + "catch (Exception e) {}"
                    + " return 0;"
            )
        );
    }

    /**
     * A script's {@code catch (Exception e)} swallows a {@link RuntimeException} thrown by a Java method that the script calls. An
     * embedder therefore cannot use a RuntimeException as an abort signal from a call made on a script's behalf (for example a
     * {@code doc[...]} lookup): a script that wraps the call in try/catch finishes normally and the signal is lost.
     */
    public void testCatchExceptionThrownByJavaCall() {
        Map<String, Object> throwing = new HashMap<>() {
            @Override
            public Object get(Object key) {
                throw new IllegalStateException("thrown from a Java call");
            }
        };
        assertEquals(1, exec("try { params.m.get('x'); return 2; } catch (Exception e) { return 1; }", Map.of("m", throwing), true));
    }

    /**
     * An {@link Error} such as {@link PainlessError} is not an {@link Exception}, so a script cannot catch it. This is the only
     * kind of throwable that gets out of a script that guards the call with {@code catch (Exception e)}.
     */
    public void testErrorIsNotCaughtByCatchException() {
        ErrorCauseWrapper e = expectScriptThrows(
            ErrorCauseWrapper.class,
            () -> exec("try { boolean x = true; while (x) {} return 2; } catch (Exception e) { return 1; }")
        );
        assertThat(e.realCause, instanceOf(PainlessError.class));
    }

    public void testMultiCatch() {
        assertEquals(
            1,
            exec(
                "try { return Integer.parseInt('f') } "
                    + "catch (NumberFormatException nfe) {return 1;} "
                    + "catch (ArrayIndexOutOfBoundsException aioobe) {return 2;} "
                    + "catch (Exception e) {return 3;}"
            )
        );

        assertEquals(
            2,
            exec(
                "try { return new int[] {}[0] } "
                    + "catch (NumberFormatException nfe) {return 1;} "
                    + "catch (ArrayIndexOutOfBoundsException aioobe) {return 2;} "
                    + "catch (Exception e) {return 3;}"
            )
        );

        assertEquals(
            3,
            exec(
                "try { throw new IllegalArgumentException('test'); } "
                    + "catch (NumberFormatException nfe) {return 1;} "
                    + "catch (ArrayIndexOutOfBoundsException aioobe) {return 2;} "
                    + "catch (Exception e) {return 3;}"
            )
        );
    }
}
