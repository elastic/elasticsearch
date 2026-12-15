/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * What {@link ChildRead} relies on from every map-like type, checked for each of them. {@link ChildRead} makes one value of the
 * children of all the maps of a row by handing every map and the same list to the reader of the type, so a reader that does
 * anything but add to the end of that list breaks rows with several maps, for its type only.
 * <p>
 * A new map-like type has to say here what one of its values looks like, or {@link #testEveryMapLikeTypeIsChecked} fails.
 */
public class MapLikeTests extends ESTestCase {

    /**
     * Values of a map-like type to check its reader with.
     *
     * @param path    a child that the type has
     * @param first   a value that holds one value for the child
     * @param second  a value that holds several values for the child
     * @param without a value that does not hold the child
     */
    private record Sample(String path, BytesRef first, BytesRef second, BytesRef without) {}

    private static Sample sample(DataType type) {
        return switch (type) {
            case FLATTENED -> new Sample(
                "host",
                new BytesRef("{\"host\":\"a\"}"),
                new BytesRef("{\"host\":[\"b\",\"a\"]}"),
                new BytesRef("{\"port\":\"1\"}")
            );
            default -> throw new AssertionError("no sample of a value for the map-like type [" + type + "], add one");
        };
    }

    private static List<DataType> mapLikeTypes() {
        return DataType.types().stream().filter(type -> MapLike.of(type) != null).toList();
    }

    public void testEveryMapLikeTypeIsChecked() {
        List<DataType> types = mapLikeTypes();
        assertThat(types, not(empty()));
        for (DataType type : types) {
            Sample sample = sample(type);
            assertThat(type.typeName(), MapLike.of(type).childType(sample.path), notNullValue());
        }
    }

    /**
     * Reading a map adds its children to the end of the list and leaves what is there, so that the maps of a row can be read
     * one after the other into one list.
     */
    public void testAReaderAddsToTheEndOfTheList() {
        for (DataType type : mapLikeTypes()) {
            Sample sample = sample(type);
            MapLike.BytesChildReader reader = MapLike.of(type).bytesChildReader(sample.path);

            List<BytesRef> first = new ArrayList<>();
            reader.read(sample.first, first);
            assertThat(type.typeName(), first, hasSize(1));
            List<BytesRef> second = new ArrayList<>();
            reader.read(sample.second, second);
            assertThat(type.typeName(), second.size(), equalTo(2));

            List<BytesRef> both = new ArrayList<>();
            reader.read(sample.first, both);
            reader.read(sample.without, both);
            reader.read(sample.second, both);
            reader.read(sample.first, both);
            List<BytesRef> expected = new ArrayList<>(first);
            expected.addAll(second);
            expected.addAll(first);
            assertThat(type.typeName(), both, equalTo(expected));
        }
    }

    public void testAMapWithoutTheChildAddsNothing() {
        for (DataType type : mapLikeTypes()) {
            Sample sample = sample(type);
            List<BytesRef> children = new ArrayList<>();
            MapLike.of(type).bytesChildReader(sample.path).read(sample.without, children);
            assertThat(type.typeName(), children, empty());
        }
    }

    /**
     * The bytes of a map belong to the block that it comes from and are reused for the next map, so a child must not refer to
     * them.
     */
    public void testChildrenDoNotReferToTheBytesOfTheMap() {
        for (DataType type : mapLikeTypes()) {
            Sample sample = sample(type);
            List<BytesRef> expected = new ArrayList<>();
            MapLike.of(type).bytesChildReader(sample.path).read(sample.second, expected);

            BytesRef map = BytesRef.deepCopyOf(sample.second);
            List<BytesRef> children = new ArrayList<>();
            MapLike.of(type).bytesChildReader(sample.path).read(map, children);
            Arrays.fill(map.bytes, (byte) 'x');
            assertThat(type.typeName(), children, equalTo(expected));
        }
    }
}
