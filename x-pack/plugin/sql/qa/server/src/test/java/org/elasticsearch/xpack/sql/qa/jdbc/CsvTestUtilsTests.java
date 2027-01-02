/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.sql.qa.jdbc;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.ql.CsvSpecReader.CsvTestCase;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Checks the expected values that JDBC assertions receive from CSV specs. */
public class CsvTestUtilsTests extends ESTestCase {

    /** A malformed expectation must never match a SQL NULL. */
    public void testDecimalRejectedForInteger() {
        expectThrows(SQLException.class, () -> readExpectedValue("i", "0.0"));
    }

    /** Integer zero must remain distinct from null. */
    public void testIntegerZero() throws Exception {
        assertEquals(0, readExpectedValue("i", "0"));
    }

    /** The same decimal literal is valid with a double schema. */
    public void testDoubleZero() throws Exception {
        assertEquals(Double.valueOf(0.0), readExpectedValue("d", "0.0"));
    }

    /** CSV specs use a literal null for missing numeric values. */
    public void testIntegerNull() throws Exception {
        assertNull(readExpectedValue("i", "null"));
    }

    /** All numeric conversions can silently swallow malformed input, including overflow. */
    public void testInvalidNumbers() {
        for (String type : new String[] { "bt", "sh", "l", "f", "d", "ul", "INT", "BigDecimal" }) {
            expectThrows(SQLException.class, () -> readExpectedValue(type, "invalid"));
        }
        expectThrows(SQLException.class, () -> readExpectedValue("bt", "128"));
    }

    /** Quoted delimiters, line breaks and empty cells must preserve the position of later numeric values. */
    public void testInlineSchema() throws Exception {
        CsvTestCase spec = new CsvTestCase();
        spec.expectedResults = " label : s | n : i | amount : d\r\n\"a|b\r\nc\"||1,5\r\ntext|NULL|2\r\n";
        try (Connection csv = CsvTestUtils.csvConnection(spec); ResultSet results = CsvTestUtils.executeCsvQuery(csv, "expected")) {
            assertTrue(results.next());
            assertTrue(results.getString(1).contains("a|b"));
            assertNull(results.getObject(2));
            assertEquals(1.5, results.getDouble(3), 0.0);
            assertTrue(results.next());
            assertNull(results.getObject(2));
            assertFalse(results.next());
        }
        spec.expectedResults += "\"x|y\"|0.0|3\r\n";
        SQLException error = expectThrows(SQLException.class, () -> CsvTestUtils.csvConnection(spec));
        assertEquals("Invalid integer value [0.0] at row 3, column 2", error.getMessage());
    }

    /** Without a declared type the driver remains responsible for inference. */
    public void testAutoDetection() throws Exception {
        CsvTestCase spec = new CsvTestCase();
        spec.expectedResults = "n\r\n0.0\r\n";
        try (Connection csv = CsvTestUtils.csvConnection(spec); ResultSet results = CsvTestUtils.executeCsvQuery(csv, "expected")) {
            assertTrue(results.next());
            assertEquals(Double.valueOf(0.0), results.getObject(1));
        }
    }

    private static Object readExpectedValue(String type, String value) throws IOException, SQLException {
        CsvTestCase spec = new CsvTestCase();
        spec.earlySchema = "n:" + type;
        spec.expectedResults = "n\r\n----\r\n" + value + "\r\n";
        try (Connection csv = CsvTestUtils.csvConnection(spec); ResultSet results = CsvTestUtils.executeCsvQuery(csv, "expected")) {
            assertTrue(results.next());
            Object result = results.getObject(1);
            assertFalse(results.next());
            return result;
        }
    }
}
