/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper.IgnoredSourceFormat;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

public class NestedValueSourceFetcherTests extends ESTestCase {

    public void testEachNestedObjectIsAnObjectOfTheArray() {
        assertThat(value("""
            {"items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]}"""), equalTo("""
            [{"qty":1,"sku":"a"},{"qty":2,"sku":"b"}]"""));
    }

    public void testASingleNestedObjectIsAnArrayOfOne() {
        assertThat(value("""
            {"items": {"sku": "a"}}"""), equalTo("""
            [{"sku":"a"}]"""));
    }

    public void testKeysAreTheDottedPathsOfTheLeaves() {
        assertThat(value("""
            {"items": [{"meta": {"source": "web", "geo": {"cc": "fr"}}, "sku": "a"}]}"""), equalTo("""
            [{"meta.geo.cc":"fr","meta.source":"web","sku":"a"}]"""));
    }

    public void testKeysAreInTheOrderOfTheirUtf8Bytes() {
        // U+FB01 is before U+1F600 in UTF-8 and after it in UTF-16, which String.compareTo uses
        assertThat(value("""
            {"items": [{"\\uD83D\\uDE00": 1, "\\uFB01": 2, "b": 3, "B": 4, "a.b": 5, "a": {"a": 6}}]}"""), equalTo("""
            [{"B":4,"a.a":6,"a.b":5,"b":3,"\uFB01":2,"\uD83D\uDE00":1}]"""));
    }

    public void testEqualObjectsAreEqualBytesWhateverTheOrderOfTheirSource() {
        assertThat(value("""
            {"items": [{"sku": "a", "meta": {"x": 1, "y": 2}}]}"""), equalTo(value("""
            {"items": [{"meta": {"y": 2, "x": 1}, "sku": "a"}]}""")));
    }

    public void testADottedKeyAndAnObjectOfTheSamePathMergeTheirValues() {
        assertThat(value("""
            {"items": [{"meta.source": "a", "meta": {"source": "b"}}]}"""), equalTo("""
            [{"meta.source":["a","b"]}]"""));
    }

    public void testASingleValueIsBareAndSeveralAreAnArrayInTheirSourceOrder() {
        assertThat(value("""
            {"items": [{"tag": ["b", "a", "b"], "one": ["x"], "bare": "y"}]}"""), equalTo("""
            [{"bare":"y","one":"x","tag":["b","a","b"]}]"""));
    }

    public void testArraysOfArraysAreOneArrayOfValues() {
        assertThat(value("""
            {"items": [{"tag": [["a", "b"], "c"]}]}"""), equalTo("""
            [{"tag":["a","b","c"]}]"""));
    }

    public void testValuesAreAsTheSourceHoldsThem() {
        assertThat(value("""
            {"items": [{"n": 60, "s": "60", "d": 1.5, "b": true, "t": "2026-01-01T00:00:00Z"}]}"""), equalTo("""
            [{"b":true,"d":1.5,"n":60,"s":"60","t":"2026-01-01T00:00:00Z"}]"""));
    }

    public void testNullsAreLeftOut() {
        assertThat(value("""
            {"items": [{"sku": null, "tag": ["a", null], "meta": {"x": null}}, null, {"sku": "b"}]}"""), equalTo("""
            [{"tag":"a"},{"sku":"b"}]"""));
    }

    public void testAnObjectWithoutValuesIsAnEmptyObject() {
        assertThat(value("""
            {"items": [{}, {"sku": null}]}"""), equalTo("""
            [{},{}]"""));
    }

    public void testAnArrayOfObjectsThatAreNotNestedMergesTheirValues() {
        assertThat(value("""
            {"items": [{"attrs": [{"k": 1}, {"k": 2, "v": "x"}]}]}"""), equalTo("""
            [{"attrs.k":[1,2],"attrs.v":"x"}]"""));
    }

    public void testANestedObjectInsideANestedObjectIsAnArrayOfItsObjects() {
        assertThat(
            value(Set.of("parts"), """
                {"items": [{"qty": 1, "parts": [{"id": "x", "w": 2}, {"id": "y"}]}, {"qty": 2, "parts": {"id": "z"}}, {"qty": 3}]}"""),
            equalTo("""
                [{"parts":[{"id":"x","w":2},{"id":"y"}],"qty":1},{"parts":[{"id":"z"}],"qty":2},{"qty":3}]""")
        );
    }

    public void testANestedObjectUnderAnObjectOfANestedObjectIsAnArrayOfItsObjects() {
        assertThat(value(Set.of("meta.parts", "meta.parts.bits"), """
            {"items": [{"meta": {"parts": [{"id": "x", "bits": [{"b": 1}, {"b": 2}]}, {"id": "y"}]}}]}"""), equalTo("""
            [{"meta.parts":[{"bits":[{"b":1},{"b":2}],"id":"x"},{"id":"y"}]}]"""));
    }

    public void testAnEmptyNestedObjectInsideANestedObjectIsLeftOut() {
        assertThat(value(Set.of("parts"), """
            {"items": [{"qty": 1, "parts": []}]}"""), equalTo("""
            [{"qty":1}]"""));
    }

    public void testTheParentOfNestedObjectsUnderAnObjectIsReadByItsPath() {
        NestedValueSourceFetcher fetcher = fetcher("order.items", Set.of());
        assertThat(fetch(fetcher, """
            {"order": {"items": [{"sku": "a"}]}}"""), contains("""
            [{"sku":"a"}]"""));
        assertThat(fetch(fetcher, """
            {"order.items": [{"sku": "a"}]}"""), contains("""
            [{"sku":"a"}]"""));
    }

    public void testNoNestedObjectsIsNoValue() {
        for (String source : List.of("{}", """
            {"items": []}""", """
            {"items": null}""", """
            {"items": [null]}""", """
            {"other": [{"sku": "a"}]}""")) {
            assertThat(source, fetch(fetcher("items", Set.of()), source), is(empty()));
        }
    }

    public void testAValueThatIsNoObjectIsIgnored() {
        List<Object> ignored = new ArrayList<>();
        List<Object> values = fetcher("items", Set.of()).fetchValues(source("""
            {"items": ["x", {"sku": "a"}, 5]}"""), 0, ignored);
        assertThat(values, contains("""
            [{"sku":"a"}]"""));
        assertThat(ignored, contains("x", 5));
    }

    public void testAValueOfANestedObjectInsideANestedObjectThatIsNoObjectIsIgnored() {
        List<Object> ignored = new ArrayList<>();
        List<Object> values = fetcher("items", Set.of("parts")).fetchValues(source("""
            {"items": [{"parts": ["x", {"id": "y"}]}]}"""), 0, ignored);
        assertThat(values, contains("""
            [{"parts":[{"id":"y"}]}]"""));
        assertThat(ignored, contains("x"));
    }

    private static String value(String source) {
        return value(Set.of(), source);
    }

    private static String value(Set<String> innerNestedPaths, String source) {
        List<Object> values = fetch(fetcher("items", innerNestedPaths), source);
        assertThat(values.size(), equalTo(1));
        return (String) values.getFirst();
    }

    private static NestedValueSourceFetcher fetcher(String path, Set<String> innerNestedPaths) {
        return new NestedValueSourceFetcher(path, innerNestedPaths, IgnoredSourceFormat.NO_IGNORED_SOURCE);
    }

    private static List<Object> fetch(NestedValueSourceFetcher fetcher, String source) {
        List<Object> ignored = new ArrayList<>();
        List<Object> values = fetcher.fetchValues(source(source), 0, ignored);
        assertThat(ignored, is(empty()));
        return values;
    }

    private static Source source(String json) {
        return Source.fromBytes(new BytesArray(json), XContentType.JSON);
    }
}
