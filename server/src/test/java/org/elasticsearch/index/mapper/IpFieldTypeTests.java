/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.mapper;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PointRangeQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.lucene.queries.BinaryDocValuesQueries;
import org.elasticsearch.lucene.queries.ScanningBinaryDocValuesRangeQuery;
import org.elasticsearch.lucene.queries.ScanningBinaryDocValuesTermInSetQuery;
import org.elasticsearch.script.ScriptCompiler;

import java.io.IOException;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL;
import static org.elasticsearch.index.mapper.BinaryDocValuesFormat.SEPARATE_COUNT;

public class IpFieldTypeTests extends FieldTypeTestCase {

    private static Query convertToDocValuesQuery(Query query) {
        return IpFieldMapper.IpFieldType.convertToDocValuesQuery(query, false, null, MOCK_CONTEXT);
    }

    private static Query convertToIndexOrDocValuesQuery(Query query) {
        return IpFieldMapper.IpFieldType.convertToIndexOrDocValuesQuery(query, false, null, MOCK_CONTEXT);
    }

    public void testValueFormat() throws Exception {
        MappedFieldType ft = new IpFieldMapper.IpFieldType("field");
        String ip = "2001:db8::2:1";
        BytesRef asBytes = new BytesRef(InetAddressPoint.encode(InetAddress.getByName(ip)));
        assertEquals(ip, ft.docValueFormat(null, null).format(asBytes));

        ip = "192.168.1.7";
        asBytes = new BytesRef(InetAddressPoint.encode(InetAddress.getByName(ip)));
        assertEquals(ip, ft.docValueFormat(null, null).format(asBytes));
    }

    public void testValueForSearch() {
        MappedFieldType ft = new IpFieldMapper.IpFieldType("field");
        String ip = "2001:db8::2:1";
        BytesRef asBytes = new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ip)));
        assertEquals(ip, ft.valueForDisplay(asBytes));

        ip = "192.168.1.7";
        asBytes = new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ip)));
        assertEquals(ip, ft.valueForDisplay(asBytes));
    }

    public void testTermQuery() {
        MappedFieldType ftIndexAndDocValues = new IpFieldMapper.IpFieldType("field", true, true);
        MappedFieldType ftOnlyIndex = new IpFieldMapper.IpFieldType("field", true, false);
        MappedFieldType ftOnlyDocValues = new IpFieldMapper.IpFieldType("field", false, true);
        MappedFieldType ftOnlyBinaryDocValues = new IpFieldMapper.IpFieldType(
            "field",
            IndexType.points(false, true),
            false,
            null,
            null,
            Collections.emptyMap(),
            false,
            false,
            true,
            false,
            SEPARATE_COUNT,
            IndexVersion.current(),
            null
        );

        String ip = "2001:db8::2:1";
        InetAddress inetIp = InetAddresses.forString(ip);
        Query query = InetAddressPoint.newExactQuery("field", inetIp);
        assertEquals(convertToIndexOrDocValuesQuery(query), ftIndexAndDocValues.termQuery(ip, MOCK_CONTEXT));
        assertEquals(query, ftOnlyIndex.termQuery(ip, MOCK_CONTEXT));
        assertEquals(convertToDocValuesQuery(query), ftOnlyDocValues.termQuery(ip, MOCK_CONTEXT));
        BytesRef encodedIp = new BytesRef(InetAddressPoint.encode(inetIp));
        assertEquals(
            new ScanningBinaryDocValuesRangeQuery("field", encodedIp, encodedIp, SEPARATE_COUNT),
            ftOnlyBinaryDocValues.termQuery(ip, MOCK_CONTEXT)
        );

        ip = "192.168.1.7";
        inetIp = InetAddresses.forString(ip);
        query = InetAddressPoint.newExactQuery("field", inetIp);
        assertEquals(convertToIndexOrDocValuesQuery(query), ftIndexAndDocValues.termQuery(ip, MOCK_CONTEXT));
        assertEquals(query, ftOnlyIndex.termQuery(ip, MOCK_CONTEXT));
        assertEquals(convertToDocValuesQuery(query), ftOnlyDocValues.termQuery(ip, MOCK_CONTEXT));
        encodedIp = new BytesRef(InetAddressPoint.encode(inetIp));
        assertEquals(
            new ScanningBinaryDocValuesRangeQuery("field", encodedIp, encodedIp, SEPARATE_COUNT),
            ftOnlyBinaryDocValues.termQuery(ip, MOCK_CONTEXT)
        );

        ip = "2001:db8::2:1";
        String prefix = ip + "/64";
        inetIp = InetAddresses.forString(ip);
        query = InetAddressPoint.newPrefixQuery("field", inetIp, 64);
        assertEquals(convertToIndexOrDocValuesQuery(query), ftIndexAndDocValues.termQuery(prefix, MOCK_CONTEXT));
        assertEquals(query, ftOnlyIndex.termQuery(prefix, MOCK_CONTEXT));
        assertEquals(convertToDocValuesQuery(query), ftOnlyDocValues.termQuery(prefix, MOCK_CONTEXT));
        assertEquals(
            new ScanningBinaryDocValuesRangeQuery(
                "field",
                new BytesRef(((PointRangeQuery) query).getLowerPoint()),
                new BytesRef(((PointRangeQuery) query).getUpperPoint()),
                SEPARATE_COUNT
            ),
            ftOnlyBinaryDocValues.termQuery(prefix, MOCK_CONTEXT)
        );

        MappedFieldType unsearchable = new IpFieldMapper.IpFieldType(
            "field",
            IndexType.NONE,
            false,
            null,
            null,
            Collections.emptyMap(),
            false,
            false,
            false,
            false,
            null,
            IndexVersion.current(),
            null
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> unsearchable.termQuery("::1", MOCK_CONTEXT));
        assertEquals("Cannot search on field [field] since it is not indexed nor has doc values.", e.getMessage());
    }

    public void testTermsQuery() {
        MappedFieldType ft = new IpFieldMapper.IpFieldType("field");

        assertEquals(
            InetAddressPoint.newSetQuery("field", InetAddresses.forString("::2"), InetAddresses.forString("::5")),
            ft.termsQuery(Arrays.asList(InetAddresses.forString("::2"), InetAddresses.forString("::5")), MOCK_CONTEXT)
        );
        assertEquals(
            InetAddressPoint.newSetQuery("field", InetAddresses.forString("::2"), InetAddresses.forString("::5")),
            ft.termsQuery(Arrays.asList("::2", "::5"), MOCK_CONTEXT)
        );

        // if the list includes a prefix query we fallback to a bool query
        assertEquals(
            new ConstantScoreQuery(
                new BooleanQuery.Builder().add(ft.termQuery("::42", MOCK_CONTEXT), Occur.SHOULD)
                    .add(ft.termQuery("::2/16", null), Occur.SHOULD)
                    .build()
            ),
            ft.termsQuery(Arrays.asList("::42", "::2/16"), MOCK_CONTEXT)
        );
    }

    public void testTermsQueryDocValuesOnly() {
        MappedFieldType sortedSet = new IpFieldMapper.IpFieldType("field", false, true);
        MappedFieldType binary = binaryDocValuesOnlyFieldType(false);
        MappedFieldType binaryArrayOrder = binaryDocValuesOnlyFieldType(true);

        List<BytesRef> encoded = List.of(
            new BytesRef(InetAddressPoint.encode(InetAddresses.forString("::2"))),
            new BytesRef(InetAddressPoint.encode(InetAddresses.forString("192.168.1.7")))
        );
        for (List<?> values : List.of(
            Arrays.asList(InetAddresses.forString("::2"), InetAddresses.forString("192.168.1.7")),
            Arrays.asList("::2", "192.168.1.7"),
            Arrays.asList(new BytesRef("::2"), new BytesRef("192.168.1.7"))
        )) {
            assertEquals(SortedSetDocValuesField.newSlowSetQuery("field", encoded), sortedSet.termsQuery(values, MOCK_CONTEXT));
            assertEquals(
                new ScanningBinaryDocValuesTermInSetQuery("field", encoded, SEPARATE_COUNT),
                binary.termsQuery(values, MOCK_CONTEXT)
            );
            assertEquals(
                new ScanningBinaryDocValuesTermInSetQuery("field", encoded, ARRAY_ORDER_INLINE_NULL),
                binaryArrayOrder.termsQuery(values, MOCK_CONTEXT)
            );
        }

        for (MappedFieldType ft : List.of(sortedSet, binary, binaryArrayOrder)) {
            assertEquals(
                new ConstantScoreQuery(
                    new BooleanQuery.Builder().add(ft.termQuery("::42", MOCK_CONTEXT), Occur.SHOULD)
                        .add(ft.termQuery("::2/16", MOCK_CONTEXT), Occur.SHOULD)
                        .build()
                ),
                ft.termsQuery(Arrays.asList("::42", "::2/16"), MOCK_CONTEXT)
            );
        }
    }

    public void testTermsQueryDocValuesOnlyMatchesDocuments() throws IOException {
        MappedFieldType ft = new IpFieldMapper.IpFieldType("field", false, true);
        String[] ips = { "::1", "::2", "::3", "10.0.0.1", "10.0.0.2", "2001:db8::2:1" };
        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            for (String ip : ips) {
                Document doc = new Document();
                doc.add(new SortedSetDocValuesField("field", new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ip)))));
                writer.addDocument(doc);
            }
            try (IndexReader reader = writer.getReader()) {
                IndexSearcher searcher = newSearcher(reader);
                assertEquals(0, searcher.count(ft.termsQuery(List.of(), MOCK_CONTEXT)));
                assertEquals(2, searcher.count(ft.termsQuery(List.of("::2", "10.0.0.1", "10.0.0.9"), MOCK_CONTEXT)));
                assertEquals(1, searcher.count(ft.termsQuery(List.of("2001:db8::2:1", "2001:db8::2:1"), MOCK_CONTEXT)));
                assertEquals(0, searcher.count(ft.termsQuery(List.of("::9", "10.9.9.9"), MOCK_CONTEXT)));
            }
        }
    }

    private static MappedFieldType binaryDocValuesOnlyFieldType(boolean arrayOrder) {
        return new IpFieldMapper.IpFieldType(
            "field",
            IndexType.points(false, true),
            false,
            null,
            null,
            Collections.emptyMap(),
            false,
            false,
            true,
            false,
            arrayOrder,
            IndexVersion.current(),
            null
        );
    }

    public void testRangeQuery() {
        MappedFieldType ft = new IpFieldMapper.IpFieldType("field");

        Query query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddressPoint.MAX_VALUE);
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery(null, null, randomBoolean(), randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("192.168.2.0"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery(null, "192.168.2.0", randomBoolean(), true, null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("192.168.1.255"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery(null, "192.168.2.0", randomBoolean(), false, null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::"), InetAddressPoint.MAX_VALUE);
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery("2001:db8::", null, true, randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::1"), InetAddressPoint.MAX_VALUE);
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery("2001:db8::", null, false, randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::"), InetAddresses.forString("2001:db8::ffff"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery("2001:db8::", "2001:db8::ffff", true, true, null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::1"), InetAddresses.forString("2001:db8::fffe"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery("2001:db8::", "2001:db8::ffff", false, false, null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::2"), InetAddresses.forString("2001:db8::"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("2001:db8::1", "2001:db8::1", false, false, null, null, null, MOCK_CONTEXT)
        );

        // Upper bound is the min IP and is not inclusive
        assertEquals(Queries.NO_DOCS_INSTANCE, ft.rangeQuery("::", "::", true, false, null, null, null, MOCK_CONTEXT));

        // Lower bound is the max IP and is not inclusive
        assertEquals(
            Queries.NO_DOCS_INSTANCE,
            ft.rangeQuery(
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                false,
                true,
                null,
                null,
                null,
                MOCK_CONTEXT
            )
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("::fffe:ffff:ffff"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("::", "0.0.0.0", true, false, null, null, null, MOCK_CONTEXT)
        );

        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::1:0:0:0"), InetAddressPoint.MAX_VALUE);
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("255.255.255.255", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false, true, null, null, null, MOCK_CONTEXT)
        );

        // lower bound is ipv4, upper bound is ipv6
        query = InetAddressPoint.newRangeQuery("field", InetAddresses.forString("192.168.1.7"), InetAddresses.forString("2001:db8::"));
        assertEquals(
            new IndexOrDocValuesQuery(query, convertToDocValuesQuery(query)),
            ft.rangeQuery("::ffff:c0a8:107", "2001:db8::", true, true, null, null, null, MOCK_CONTEXT)
        );

        ft = new IpFieldMapper.IpFieldType("field", true, false);

        assertEquals(
            InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddressPoint.MAX_VALUE),
            ft.rangeQuery(null, null, randomBoolean(), randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        ft = new IpFieldMapper.IpFieldType("field", false);

        assertEquals(
            convertToDocValuesQuery(InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddressPoint.MAX_VALUE)),
            ft.rangeQuery(null, null, randomBoolean(), randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("192.168.2.0"))
            ),
            ft.rangeQuery(null, "192.168.2.0", randomBoolean(), true, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("192.168.1.255"))
            ),
            ft.rangeQuery(null, "192.168.2.0", randomBoolean(), false, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::"), InetAddressPoint.MAX_VALUE)
            ),
            ft.rangeQuery("2001:db8::", null, true, randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::1"), InetAddressPoint.MAX_VALUE)
            ),
            ft.rangeQuery("2001:db8::", null, false, randomBoolean(), null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::"), InetAddresses.forString("2001:db8::ffff"))
            ),
            ft.rangeQuery("2001:db8::", "2001:db8::ffff", true, true, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::1"), InetAddresses.forString("2001:db8::fffe"))
            ),
            ft.rangeQuery("2001:db8::", "2001:db8::ffff", false, false, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("2001:db8::2"), InetAddresses.forString("2001:db8::"))
            ),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("2001:db8::1", "2001:db8::1", false, false, null, null, null, MOCK_CONTEXT)
        );

        // Upper bound is the min IP and is not inclusive
        assertEquals(Queries.NO_DOCS_INSTANCE, ft.rangeQuery("::", "::", true, false, null, null, null, MOCK_CONTEXT));

        // Lower bound is the max IP and is not inclusive
        assertEquals(
            Queries.NO_DOCS_INSTANCE,
            ft.rangeQuery(
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
                false,
                true,
                null,
                null,
                null,
                MOCK_CONTEXT
            )
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::"), InetAddresses.forString("::fffe:ffff:ffff"))
            ),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("::", "0.0.0.0", true, false, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("::1:0:0:0"), InetAddressPoint.MAX_VALUE)
            ),
            // same lo/hi values but inclusive=false so this won't match anything
            ft.rangeQuery("255.255.255.255", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", false, true, null, null, null, MOCK_CONTEXT)
        );

        assertEquals(
            // lower bound is ipv4, upper bound is ipv6
            convertToDocValuesQuery(
                InetAddressPoint.newRangeQuery("field", InetAddresses.forString("192.168.1.7"), InetAddresses.forString("2001:db8::"))
            ),
            ft.rangeQuery("::ffff:c0a8:107", "2001:db8::", true, true, null, null, null, MOCK_CONTEXT)
        );

        MappedFieldType unsearchable = new IpFieldMapper.IpFieldType(
            "field",
            IndexType.NONE,
            false,
            null,
            null,
            Collections.emptyMap(),
            false,
            false,
            false,
            false,
            null,
            IndexVersion.current(),
            null
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> unsearchable.rangeQuery("::1", "2001::", true, true, null, null, null, MOCK_CONTEXT)
        );
        assertEquals("Cannot search on field [field] since it is not indexed nor has doc values.", e.getMessage());
    }

    private static MappedFieldType columnarBinaryFieldType(BinaryDocValuesFormat format) {
        return columnarBinaryFieldType(format, false);
    }

    private static MappedFieldType columnarBinaryFieldType(BinaryDocValuesFormat format, boolean indexed) {
        return new IpFieldMapper.IpFieldType(
            "field",
            IndexType.points(indexed, true),
            false,
            null,
            null,
            Collections.emptyMap(),
            false,
            false,
            true,
            false,
            format,
            IndexVersion.current(),
            null
        );
    }

    public void testColumnarQueries() {
        for (BinaryDocValuesFormat format : List.of(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, BinaryDocValuesFormat.PLAIN)) {
            MappedFieldType ft = columnarBinaryFieldType(format);
            BinaryDocValuesQueries queries = BinaryDocValuesQueries.forFormat(format);

            String ip = "2001:db8::2:1";
            BytesRef encoded = new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ip)));
            assertEquals(queries.term("field", encoded), ft.termQuery(ip, MOCK_CONTEXT));

            Query prefix = InetAddressPoint.newPrefixQuery("field", InetAddresses.forString(ip), 64);
            BytesRef lower = new BytesRef(((PointRangeQuery) prefix).getLowerPoint());
            BytesRef upper = new BytesRef(((PointRangeQuery) prefix).getUpperPoint());
            assertEquals(queries.range("field", lower, upper, true, true), ft.termQuery(ip + "/64", MOCK_CONTEXT));

            Query range = InetAddressPoint.newRangeQuery(
                "field",
                InetAddresses.forString("192.168.1.7"),
                InetAddresses.forString("2001:db8::")
            );
            assertEquals(
                queries.range(
                    "field",
                    new BytesRef(((PointRangeQuery) range).getLowerPoint()),
                    new BytesRef(((PointRangeQuery) range).getUpperPoint()),
                    true,
                    true
                ),
                ft.rangeQuery("192.168.1.7", "2001:db8::", true, true, null, null, null, MOCK_CONTEXT)
            );
        }
    }

    public void testColumnarQueriesWithPoints() {
        for (BinaryDocValuesFormat format : List.of(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, BinaryDocValuesFormat.PLAIN)) {
            MappedFieldType ft = columnarBinaryFieldType(format, true);
            BinaryDocValuesQueries queries = BinaryDocValuesQueries.forFormat(format);

            String ip = "2001:db8::2:1";
            Query exact = InetAddressPoint.newExactQuery("field", InetAddresses.forString(ip));
            BytesRef encoded = new BytesRef(InetAddressPoint.encode(InetAddresses.forString(ip)));
            assertEquals(new IndexOrDocValuesQuery(exact, queries.term("field", encoded)), ft.termQuery(ip, MOCK_CONTEXT));

            Query prefix = InetAddressPoint.newPrefixQuery("field", InetAddresses.forString(ip), 64);
            BytesRef lower = new BytesRef(((PointRangeQuery) prefix).getLowerPoint());
            BytesRef upper = new BytesRef(((PointRangeQuery) prefix).getUpperPoint());
            assertEquals(
                new IndexOrDocValuesQuery(prefix, queries.range("field", lower, upper, true, true)),
                ft.termQuery(ip + "/64", MOCK_CONTEXT)
            );

            Query range = InetAddressPoint.newRangeQuery(
                "field",
                InetAddresses.forString("192.168.1.7"),
                InetAddresses.forString("2001:db8::")
            );
            BytesRef rangeLower = new BytesRef(((PointRangeQuery) range).getLowerPoint());
            BytesRef rangeUpper = new BytesRef(((PointRangeQuery) range).getUpperPoint());
            assertEquals(
                new IndexOrDocValuesQuery(range, queries.range("field", rangeLower, rangeUpper, true, true)),
                ft.rangeQuery("192.168.1.7", "2001:db8::", true, true, null, null, null, MOCK_CONTEXT)
            );
        }
    }

    public void testColumnarTermsQuery() {
        MappedFieldType ft = columnarBinaryFieldType(BinaryDocValuesFormat.COLUMNAR_PAYLOAD);
        BinaryDocValuesQueries queries = BinaryDocValuesQueries.forFormat(BinaryDocValuesFormat.COLUMNAR_PAYLOAD);
        BytesRef first = new BytesRef(InetAddressPoint.encode(InetAddresses.forString("192.168.1.7")));
        BytesRef second = new BytesRef(InetAddressPoint.encode(InetAddresses.forString("2001:db8::2:1")));
        BooleanQuery.Builder expected = new BooleanQuery.Builder();
        expected.add(queries.term("field", first), Occur.SHOULD);
        expected.add(queries.term("field", second), Occur.SHOULD);
        assertEquals(new ConstantScoreQuery(expected.build()), ft.termsQuery(List.of("192.168.1.7", "2001:db8::2:1"), MOCK_CONTEXT));
    }

    public void testFetchSourceValue() throws IOException {
        MappedFieldType mapper = new IpFieldMapper.Builder("field", ScriptCompiler.NONE, defaultIndexSettings()).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
        assertEquals(List.of("2001:db8::2:1"), fetchSourceValue(mapper, "2001:db8::2:1"));
        assertEquals(List.of("2001:db8::2:1"), fetchSourceValue(mapper, "2001:db8:0:0:0:0:2:1"));
        assertEquals(List.of("::1"), fetchSourceValue(mapper, "0:0:0:0:0:0:0:1"));

        MappedFieldType nullValueMapper = new IpFieldMapper.Builder("field", ScriptCompiler.NONE, defaultIndexSettings()).nullValue(
            "2001:db8:0:0:0:0:2:7"
        ).build(MapperBuilderContext.root(false, false)).fieldType();
        assertEquals(List.of("2001:db8::2:7"), fetchSourceValue(nullValueMapper, null));
    }
}
