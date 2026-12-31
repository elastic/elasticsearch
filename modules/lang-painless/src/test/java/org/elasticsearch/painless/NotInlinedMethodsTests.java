/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import org.elasticsearch.painless.api.NotInlinedMethods;
import org.elasticsearch.painless.lookup.PainlessConstructor;
import org.elasticsearch.painless.lookup.PainlessLookup;
import org.elasticsearch.painless.lookup.PainlessLookupBuilder;
import org.elasticsearch.painless.lookup.PainlessMethod;
import org.elasticsearch.painless.spi.PainlessTestScript;

import java.lang.invoke.MethodHandleInfo;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.Bidi;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class NotInlinedMethodsTests extends ScriptTestCase {

    private static PainlessLookup lookup() {
        return PainlessLookupBuilder.buildFromWhitelists(PAINLESS_BASE_WHITELIST, new HashMap<>(), new HashMap<>());
    }

    public void testSystemArraycopyIsReplaced() {
        PainlessLookup lookup = lookup();

        PainlessMethod method = lookup.lookupPainlessMethod(System.class, true, "arraycopy", 5);

        assertThat(method.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        assertThat(lookup.lookupPainlessMethod(System.class, false, "arraycopy", 5), nullValue());
    }

    public void testScriptCallsReplacedArraycopy() {
        Object copied = exec("int[] a = new int[] {1, 2, 3, 4}; int[] b = new int[4]; System.arraycopy(a, 0, b, 1, 3); return b;");

        assertArrayEquals(new int[] { 0, 1, 2, 3 }, (int[]) copied);
    }

    public void testListMethodsAreReplaced() {
        PainlessLookup lookup = lookup();

        for (Map.Entry<String, Integer> method : Map.of("set", 2, "add", 2, "addAll", 2, "remove", 1, "subList", 2, "listIterator", 1)
            .entrySet()) {
            PainlessMethod replaced = lookup.lookupPainlessMethod(List.class, false, method.getKey(), method.getValue());
            assertThat(method.getKey(), replaced.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        }
    }

    public void testScriptCallsReplacedListMethods() {
        assertEquals(List.of(1, 9, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); l.set(1, 9); return l;"));
        assertEquals(List.of(1, 5, 2), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(1, 5); return l;"));
        assertEquals(List.of(1, 7, 8, 2), exec("List l = new ArrayList(); l.add(1); l.add(2); l.addAll(1, [7, 8]); return l;"));
        assertEquals(List.of(1, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); l.remove(1); return l;"));
        assertEquals(List.of(2, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); return l.subList(1, 3);"));
        assertEquals(3, exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); return l.listIterator(2).next();"));
    }

    public void testListStoreThroughBracketsCallsReplacedSet() {
        assertEquals(List.of(1, 9), exec("List l = new ArrayList(); l.add(1); l.add(2); l[1] = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l[1] = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l.1 = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l.set(1, 9); return l;"));
    }

    public void testDefListStoreHandlesCallTheReplacedSet() {
        MethodHandleInfo store = MethodHandles.lookup().revealDirect(Def.lookupArrayStore(ArrayList.class));

        assertThat(store.getDeclaringClass(), equalTo(NotInlinedMethods.class));
        assertThat(store.getName(), equalTo("set"));
    }

    public void testListMethodsKeepTheirExceptions() {
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("List l = new ArrayList(); l.set(0, 1);"));
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("def l = new ArrayList(); l[3] = 1;"));
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("List l = new ArrayList(); l.remove(2);"));
    }

    public void testConstructorsAreReplaced() {
        PainlessLookup lookup = lookup();

        assertThat(lookup.lookupPainlessConstructor(BigInteger.class, 2).replacement().getName(), equalTo("newBigInteger"));
        assertThat(lookup.lookupPainlessConstructor(Bidi.class, 6).replacement().getName(), equalTo("newBidi"));
        assertThat(
            lookup.lookupPainlessConstructor(IllformedLocaleException.class, 2).replacement().getName(),
            equalTo("newIllformedLocaleException")
        );
    }

    public void testScriptCreatesObjectsThroughReplacedConstructors() {
        assertEquals(new BigInteger("ff", 16), exec("return new BigInteger('ff', 16);"));
        assertEquals(255, exec("BigInteger b = new BigInteger('ff', 16); return b.intValue();"));
        assertEquals(3, exec("return new IllformedLocaleException('bad', 3).getErrorIndex();"));
        assertEquals(
            true,
            exec("char[] text = new char[] {(char) 97, (char) 98}; return new Bidi(text, 0, null, 0, 2, 0).isLeftToRight();")
        );
        assertEquals(255, exec("def b = new BigInteger('ff', 16); return b.intValue();"));
    }

    public void testNewCallsTheReplacementInsteadOfTheConstructor() {
        String bytecode = Debugger.toString("return new BigInteger('ff', 16);");

        assertThat(bytecode, containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.newBigInteger ("));
        assertThat(bytecode, not(containsString("NEW java/math/BigInteger")));
        assertThat(bytecode, not(containsString("INVOKESPECIAL java/math/BigInteger.<init>")));
    }

    public void testConstructorReferenceCallsTheReplacement() {
        assertEquals(
            new BigInteger("ff", 16),
            exec("Map m = new HashMap(); m.put('k', 'ff'); m.merge('k', 16, BigInteger::new); return m.get('k');")
        );
    }

    public void testReplacedConstructorKeepsItsExceptions() {
        expectScriptThrows(NumberFormatException.class, () -> exec("return new BigInteger('xyz', 16);"));
    }

    public void testIntegralToStringMethodsAreReplaced() {
        PainlessLookup lookup = lookup();

        for (Class<?> clazz : List.of(Byte.class, Short.class, Integer.class, Long.class)) {
            PainlessMethod replaced = lookup.lookupPainlessMethod(clazz, true, "toString", 1);
            assertThat(clazz.getName(), replaced.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        }
    }

    public void testScriptCallsReplacedToString() {
        assertEquals("-2147483648", exec("return Integer.toString(Integer.MIN_VALUE);"));
        assertEquals("-9223372036854775808", exec("return Long.toString(Long.MIN_VALUE);"));
        assertEquals("-128", exec("return Byte.toString((byte) -128);"));
        assertEquals("32767", exec("return Short.toString((short) 32767);"));
    }

    public void testStringConcatenationConvertsIntegralOperandsThroughTheReplacedMethods() {
        for (String type : List.of("byte", "short", "int", "long")) {
            String source = type + " x = 1; return 'a' + x + 'b';";
            String bytecode = Debugger.toString(source);

            assertThat(source, bytecode, containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString ("));
            assertThat(source, bytecode, containsString("INVOKEDYNAMIC concat(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)"));
            assertEquals(source, "a1b", exec(source));
        }
    }

    public void testStringConcatenationOfOtherOperandsIsNotConverted() {
        for (String declaration : List.of(
            "char x = (char) 1;",
            "boolean x = true;",
            "float x = 1.0f;",
            "double x = 1.0;",
            "String x = 's';"
        )) {
            String bytecode = Debugger.toString(declaration + " return 'a' + x;");

            assertThat(declaration, bytecode, not(containsString("NotInlinedMethods.toString")));
        }
    }

    public void testStringConcatenationConvertsIntegralOperandsWhenAllocationIsTracked() {
        CompilerSettings settings = new CompilerSettings();
        settings.setMaxAllocationBytes(1024 * 1024L);

        String bytecode = Debugger.toString(
            PainlessTestScript.class,
            "int x = 1; long y = 2; return 'a' + x + y;",
            settings,
            PAINLESS_BASE_WHITELIST
        );

        assertThat(bytecode, containsString("$allocBytes"));
        assertThat(
            bytecode,
            containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString (I)Ljava/lang/String;")
        );
        assertThat(
            bytecode,
            containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString (J)Ljava/lang/String;")
        );
    }

    public void testStringConcatenationResults() {
        assertEquals("-2147483648:-9223372036854775808", exec("return Integer.MIN_VALUE + ':' + Long.MIN_VALUE;"));
        assertEquals("ab1", exec("String s = 'ab'; s += 1; return s;"));
        assertEquals("1x2", exec("int a = 1; long b = 2; return a + 'x' + b;"));
        assertEquals("3", exec("return '' + (1 + 2);"));
    }

    public void testScriptCallsReplacedNumberAndCharacterMethods() {
        assertEquals("LATIN CAPITAL LETTER A", exec("return Character.getName(65);"));
        assertEquals(1, exec("char[] c = new char[2]; return Character.toChars(65, c, 0);"));
        assertEquals("101", exec("return Integer.toBinaryString(5);"));
        assertEquals("ff", exec("return Integer.toHexString(255);"));
        assertEquals("10", exec("return Integer.toOctalString(8);"));
        assertEquals("ff", exec("return Integer.toString(255, 16);"));
        assertEquals("4294967295", exec("return Integer.toUnsignedString(-1);"));
        assertEquals("ffffffff", exec("return Integer.toUnsignedString(-1, 16);"));
        assertEquals("101", exec("return Long.toBinaryString(5L);"));
        assertEquals("ff", exec("return Long.toHexString(255L);"));
        assertEquals("10", exec("return Long.toOctalString(8L);"));
        assertEquals("ff", exec("return Long.toString(255L, 16);"));
        assertEquals("18446744073709551615", exec("return Long.toUnsignedString(-1L);"));
        assertEquals("ffffffffffffffff", exec("return Long.toUnsignedString(-1L, 16);"));
        assertEquals(new BigDecimal("1024"), exec("return new BigDecimal('2').pow(10);"));
        assertEquals(new BigInteger("7"), exec("return new BigInteger('5').setBit(1);"));
        assertEquals(new BigInteger("4"), exec("return new BigInteger('5').clearBit(0);"));
        assertEquals(new BigInteger("4"), exec("return new BigInteger('5').flipBit(0);"));
        assertEquals(new BigInteger("20"), exec("return new BigInteger('5').shiftLeft(2);"));
        assertEquals(new BigInteger("2"), exec("return new BigInteger('5').shiftRight(1);"));
        assertEquals("101", exec("return new BigInteger('5').toString(2);"));
    }

    public void testScriptCallsReplacedStringMethods() {
        assertEquals("bc", exec("char[] c = new char[] {(char) 97, (char) 98, (char) 99}; return String.copyValueOf(c, 1, 2);"));
        assertEquals(98, exec("char[] c = new char[2]; 'abc'.getChars(0, 2, c, 0); return (int) c[1];"));
        assertEquals("bcd", exec("return 'abcd'.substring(1);"));
        assertEquals("bc", exec("return 'abcd'.substring(1, 3);"));
    }

    public void testScriptCallsReplacedStringBuilderMethods() {
        for (String type : List.of("StringBuilder", "StringBuffer")) {
            String init = type + " s = new " + type + "('abc'); ";
            assertEquals("abcy", exec(init + "s.append('xyz', 1, 2); return s.toString();"));
            assertEquals("abc5", exec(init + "s.append(5); return s.toString();"));
            assertEquals("bc", exec(init + "s.delete(0, 1); return s.toString();"));
            assertEquals("ac", exec(init + "s.deleteCharAt(1); return s.toString();"));
            assertEquals(98, exec(init + "char[] c = new char[2]; s.getChars(0, 2, c, 0); return (int) c[1];"));
            assertEquals("Xbc", exec(init + "s.replace(0, 1, 'X'); return s.toString();"));
            assertEquals("Zbc", exec(init + "s.setCharAt(0, (char) 'Z'); return s.toString();"));
            assertEquals("a", exec(init + "s.setLength(1); return s.toString();"));
            assertEquals("bc", exec(init + "return s.substring(1, 3);"));
            assertEquals("bc", exec(init + "return s.substring(1);"));
            assertEquals("a5bc", exec(init + "s.insert(1, 5); return s.toString();"));
        }
        assertEquals("aby", exec("Appendable a = new StringBuilder('ab'); a.append('xyz', 1, 2); return a.toString();"));
    }

    public void testScriptCallsReplacedUtilityMethods() {
        assertEquals(4, exec("return WeekFields.of(DayOfWeek.MONDAY, 4).getMinimalDaysInFirstWeek();"));
        assertEquals(
            4,
            exec(
                "BitSet b = new BitSet(); b.set(1); b.set(2, 4); b.flip(0); b.flip(5, 7); "
                    + "b.clear(1); b.clear(2, 3); b.set(7, 9, true); b.set(5, 7, false); return b.cardinality();"
            )
        );
        assertEquals(2000, exec("Calendar c = Calendar.getInstance(); c.set(Calendar.YEAR, 2000); return c.get(Calendar.YEAR);"));
        assertEquals(false, exec("Calendar c = Calendar.getInstance(); c.clear(Calendar.MONTH); return c.isSet(Calendar.MONTH);"));
        assertEquals(2000, exec("return new Calendar.Builder().set(Calendar.YEAR, 2000).build().get(Calendar.YEAR);"));
        assertEquals("0203", exec("return HexFormat.of().formatHex(new byte[] {(byte) 1, (byte) 2, (byte) 3}, 1, 3);"));
        assertArrayEquals(new byte[] { 2 }, (byte[]) exec("return HexFormat.of().parseHex('0203', 0, 2);"));
        assertEquals(
            List.of(7),
            exec(
                "Vector v = new Vector(); v.add(1); v.insertElementAt(5, 0); v.setElementAt(7, 1); "
                    + "v.removeElementAt(0); return new ArrayList(v);"
            )
        );
        assertEquals(
            List.of(1, 3, 2),
            exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); Collections.swap(l, 0, 2); Collections.rotate(l, 1); return l;")
        );
        assertArrayEquals(new String[] { "a", "b,c" }, (String[]) exec("return /,/.split('a,b,c', 2);"));
    }

    public void testScriptCallsReplacedTextMethods() {
        assertArrayEquals(
            new Object[] { "b", "a" },
            (Object[]) exec(
                "byte[] l = new byte[] {(byte) 1, (byte) 1}; Object[] o = new Object[] {'a', 'b'}; "
                    + "Bidi.reorderVisually(l, 0, o, 0, 2); return o;"
            )
        );
        // A script cannot create a MessageFormat, so only the lookup shows that setFormat is replaced.
        assertThat(
            lookup().lookupPainlessMethod(MessageFormat.class, false, "setFormat", 2).javaMethod().getDeclaringClass(),
            equalTo(NotInlinedMethods.class)
        );
        assertEquals(
            true,
            exec(
                "AttributedString s = new AttributedString('abc'); "
                    + "s.addAttribute(AttributedCharacterIterator.Attribute.LANGUAGE, 'en', 0, 2); "
                    + "Map m = new HashMap(); m.put(AttributedCharacterIterator.Attribute.LANGUAGE, 'fr'); s.addAttributes(m, 2, 3); "
                    + "return s.getIterator().getAllAttributeKeys().size() == 1;"
            )
        );
    }

    public void testEveryMethodReplacesOneAllowlistedMethod() {
        PainlessLookup lookup = lookup();
        Map<Method, Integer> staticReplacements = new HashMap<>();
        Set<Method> replacements = new HashSet<>();
        for (Class<?> clazz : lookup.getClasses()) {
            for (PainlessMethod method : lookup.lookupPainlessClass(clazz).staticMethods.values()) {
                if (method.javaMethod().getDeclaringClass() == NotInlinedMethods.class) {
                    staticReplacements.merge(method.javaMethod(), 1, Integer::sum);
                    replacements.add(method.javaMethod());
                }
            }
            for (PainlessConstructor constructor : lookup.lookupPainlessClass(clazz).constructors.values()) {
                if (constructor.replacement() != null && constructor.replacement().getDeclaringClass() == NotInlinedMethods.class) {
                    replacements.add(constructor.replacement());
                }
            }
            // Instance methods are copied into the subclasses of the class that allowlists them.
            for (PainlessMethod method : lookup.lookupPainlessClass(clazz).methods.values()) {
                if (method.javaMethod().getDeclaringClass() == NotInlinedMethods.class) {
                    replacements.add(method.javaMethod());
                }
            }
        }

        Set<Method> declared = Arrays.stream(NotInlinedMethods.class.getMethods())
            .filter(method -> method.getDeclaringClass() == NotInlinedMethods.class)
            .collect(Collectors.toSet());
        assertThat(replacements, equalTo(declared));
        staticReplacements.forEach((method, count) -> assertThat(method.getName(), count, equalTo(1)));
    }
}
