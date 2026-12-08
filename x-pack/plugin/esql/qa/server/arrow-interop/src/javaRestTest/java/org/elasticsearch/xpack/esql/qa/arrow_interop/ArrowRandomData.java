/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.arrow_interop;

import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.test.ESTestCase;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The fields of the randomized comparison of Arrow with JSON in {@link ArrowInteropIT}: how to map a field, how to generate its values,
 * and how to turn what the JSON and Arrow responses have for it into the same comparable value.
 * <p>
 * Values are generated with the randomness of the test, so that a failure is reproduced with the seed of the test.
 */
final class ArrowRandomData {

    /**
     * A field of the generated documents.
     *
     * @param name        name of the field
     * @param mapping     JSON of its mapping
     * @param elasticType type of the field in ES|QL, which both the JSON response and the Arrow metadata state
     * @param generate    generates a value to index, or {@code null} for no value. It returns a list for several values.
     * @param fromJson    turns a single value of the JSON response (an element, for several values) into a comparable value
     * @param fromArrow   same for what the clients decoded, from the {@code arrowDetail} of the column
     * @param arrowDetail the key of the column that the clients' output has the values to compare in: {@code values}, or the more precise
     *                    {@code rawValues} or {@code geojson}. The latter are only in the output if the test asks for them.
     */
    record Field(
        String name,
        String mapping,
        String elasticType,
        Supplier<Object> generate,
        Function<Object, Object> fromJson,
        Function<Object, Object> fromArrow,
        String arrowDetail
    ) {}

    private ArrowRandomData() {}

    private static Field field(
        String name,
        String mapping,
        String elasticType,
        Supplier<Object> generate,
        Function<Object, Object> fromJson,
        Function<Object, Object> fromArrow
    ) {
        return new Field(name, mapping, elasticType, generate, fromJson, fromArrow, "values");
    }

    /** What the clients print for a single-valued field, and what to compare it with, is often the same. */
    private static Field field(String name, String mapping, String elasticType, Supplier<Object> generate, Function<Object, Object> both) {
        return field(name, mapping, elasticType, generate, both, both);
    }

    private static Object integer(Object value) {
        return new BigInteger(value.toString());
    }

    private static Object floating(Object value) {
        return ((Number) value).doubleValue();
    }

    private static Object text(Object value) {
        return value;
    }

    private static String simpleMapping(String type) {
        return "{\"type\": \"" + type + "\"}";
    }

    /** Some values at the limits, and otherwise anything. */
    private static long randomLong(long... limits) {
        return ESTestCase.randomBoolean() ? limits[ESTestCase.randomIntBetween(0, limits.length - 1)] : ESTestCase.randomLong();
    }

    /** Never a negative zero, which a client prints as a zero. */
    private static double randomDouble() {
        return switch (ESTestCase.randomIntBetween(0, 3)) {
            case 0 -> ESTestCase.randomIntBetween(-1000, 1000);
            case 1 -> ESTestCase.randomDoubleBetween(-1000, 1000, true);
            case 2 -> finiteDouble(Double.longBitsToDouble(ESTestCase.randomLong()));
            case 3 -> ESTestCase.randomFrom(Double.MIN_VALUE, Double.MAX_VALUE, -Double.MAX_VALUE, 1e20, 1e21, 123456789012345678e5);
            default -> throw new AssertionError();
        };
    }

    private static double finiteDouble(double value) {
        return Double.isFinite(value) ? value + 0.0 : 1.5;
    }

    /**
     * Without the byte order mark: {@code apache-arrow} decodes strings with a {@code TextDecoder}, which drops a BOM at the start of the
     * string. That is a limitation of the library, that the data in the response doesn't have.
     */
    private static String randomKeyword() {
        return ESTestCase.randomRealisticUnicodeOfLengthBetween(0, 40).replace('\uFEFF', '?');
    }

    private static String randomAddress() {
        try {
            return NetworkAddress.format(InetAddress.getByAddress(ESTestCase.randomByteArrayOfLength(ESTestCase.randomBoolean() ? 4 : 16)));
        } catch (UnknownHostException e) {
            throw new AssertionError(e);
        }
    }

    private static String randomVersion() {
        String version = ESTestCase.randomIntBetween(0, 99)
            + "."
            + ESTestCase.randomIntBetween(0, 99)
            + "."
            + ESTestCase.randomIntBetween(0, 99);
        return ESTestCase.randomBoolean() ? version : version + "-" + ESTestCase.randomAlphaOfLengthBetween(1, 6);
    }

    /** One to several values, which are a scalar if there is a single one, and none if there is none. */
    private static Supplier<Object> several(Supplier<Object> value) {
        return () -> {
            int count = ESTestCase.randomIntBetween(0, 4);
            if (count == 0) {
                return null;
            }
            List<Object> values = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                values.add(value.get());
            }
            return count == 1 ? values.get(0) : values;
        };
    }

    private static final Pattern POINT = Pattern.compile("POINT \\(([^ ]+) ([^ ]+)\\)");

    /** The coordinates of the WKT of a point. */
    private static Object pointFromWkt(Object wkt) {
        Matcher matcher = POINT.matcher((String) wkt);
        if (matcher.matches() == false) {
            throw new AssertionError("Not a point: " + wkt);
        }
        return List.of(Double.parseDouble(matcher.group(1)), Double.parseDouble(matcher.group(2)));
    }

    /** The coordinates of a GeoJSON point. */
    private static Object pointFromGeoJson(Object geoJson) {
        Map<?, ?> point = (Map<?, ?>) geoJson;
        if ("Point".equals(point.get("type")) == false) {
            throw new AssertionError("Not a point: " + geoJson);
        }
        return ((List<?>) point.get("coordinates")).stream().map(c -> ((Number) c).doubleValue()).toList();
    }

    private static BigInteger nanos(Instant instant) {
        return BigInteger.valueOf(instant.getEpochSecond())
            .multiply(BigInteger.valueOf(1_000_000_000L))
            .add(BigInteger.valueOf(instant.getNano()));
    }

    /** All the types that the clients can decode and that have a simple generator. {@code id}, to sort the documents, is not one. */
    static List<Field> fields() {
        return List.of(
            field(
                "int",
                simpleMapping("integer"),
                "integer",
                () -> (int) randomLong(Integer.MIN_VALUE, Integer.MAX_VALUE, 0, -1),
                ArrowRandomData::integer
            ),
            field("lng", simpleMapping("long"), "long", () -> randomLong(Long.MIN_VALUE, Long.MAX_VALUE, 0, -1), ArrowRandomData::integer),
            field("dbl", simpleMapping("double"), "double", ArrowRandomData::randomDouble, ArrowRandomData::floating),
            field(
                "ul",
                simpleMapping("unsigned_long"),
                "unsigned_long",
                // As a string, as there is no Java type for it in the request
                () -> new BigInteger(ESTestCase.randomIntBetween(1, 64), ESTestCase.random()).toString(),
                ArrowRandomData::integer
            ),
            field("kw", simpleMapping("keyword"), "keyword", ArrowRandomData::randomKeyword, ArrowRandomData::text),
            field("tx", simpleMapping("text"), "text", ArrowRandomData::randomKeyword, ArrowRandomData::text),
            field("bool", simpleMapping("boolean"), "boolean", ESTestCase::randomBoolean, Function.identity()),
            field(
                "dt",
                simpleMapping("date"),
                "date",
                // From 1900 to 2200
                () -> ESTestCase.randomLongBetween(-2_208_988_800_000L, 7_258_118_400_000L),
                json -> Instant.parse((String) json).toEpochMilli(),
                arrow -> ((Number) arrow).longValue()
            ),
            new Field("dn", simpleMapping("date_nanos"), "date_nanos", () -> {
                long nanos = ESTestCase.randomNonNegativeLong();
                return Instant.ofEpochSecond(nanos / 1_000_000_000L, nanos % 1_000_000_000L).toString();
            }, json -> nanos(Instant.parse((String) json)), ArrowRandomData::integer, "rawValues"),
            field("ip", simpleMapping("ip"), "ip", ArrowRandomData::randomAddress, json -> {
                return Base64.getEncoder().encodeToString(InetAddresses.forString((String) json).getAddress());
            }, arrow -> ((Map<?, ?>) arrow).get("base64")),
            field("v", simpleMapping("version"), "version", ArrowRandomData::randomVersion, ArrowRandomData::text),
            new Field(
                "gp",
                simpleMapping("geo_point"),
                "geo_point",
                () -> Map.of("lon", ESTestCase.randomDoubleBetween(-180, 180, true), "lat", ESTestCase.randomDoubleBetween(-90, 90, true)),
                ArrowRandomData::pointFromWkt,
                ArrowRandomData::pointFromGeoJson,
                "geojson"
            ),
            field(
                "dv",
                "{\"type\": \"dense_vector\", \"dims\": 3, \"index\": false}",
                "dense_vector",
                () -> List.of(ESTestCase.randomFloat(), ESTestCase.randomFloat() * 1000, 0.0f - ESTestCase.randomFloat()),
                // The JSON response has the shortest representation of the floats, and the clients have them as doubles
                json -> ((Number) json).floatValue(),
                arrow -> ((Number) arrow).floatValue()
            ),
            field("mvk", simpleMapping("keyword"), "keyword", several(ArrowRandomData::randomKeyword), ArrowRandomData::text),
            field(
                "mvl",
                simpleMapping("long"),
                "long",
                several(() -> randomLong(Long.MIN_VALUE, Long.MAX_VALUE, 0, -1)),
                ArrowRandomData::integer
            )
        );
    }
}
