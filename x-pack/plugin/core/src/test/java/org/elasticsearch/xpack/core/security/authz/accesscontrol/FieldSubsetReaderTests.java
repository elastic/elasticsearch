/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.authz.accesscontrol;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Fields;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PointValues.IntersectVisitor;
import org.apache.lucene.index.PointValues.Relation;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.index.TermsEnum.SeekStatus;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.AssertingLeafReader;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.IgnoreMalformedStoredValues;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.OnFailureStoredValues;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.index.mapper.blockloader.ConstantNull;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.flattened.KeyFilteredSlots;
import org.elasticsearch.index.mapper.flattened.UnmappedSinkFieldMapper;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition;
import org.elasticsearch.xpack.core.security.support.Automatons;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

/** Simple tests for this filterreader */
public class FieldSubsetReaderTests extends MapperServiceTestCase {

    /**
     * test filtering two string fields
     */
    public void testIndexed() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        Set<String> seenFields = new HashSet<>();
        for (FieldInfo info : segmentReader.getFieldInfos()) {
            seenFields.add(info.name);
        }
        assertEquals(Collections.singleton("fieldA"), seenFields);
        assertNotNull(segmentReader.terms("fieldA"));
        assertNull(segmentReader.terms("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two int points
     */
    public void testPoints() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 points
        Document doc = new Document();
        doc.add(new IntPoint("fieldA", 1));
        doc.add(new IntPoint("fieldB", 2));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        PointValues points = segmentReader.getPointValues("fieldA");
        assertNull(segmentReader.getPointValues("fieldB"));

        // size statistic
        assertEquals(1, points.size());

        // doccount statistic
        assertEquals(1, points.getDocCount());

        // min statistic
        assertNotNull(points.getMinPackedValue());

        // max statistic
        assertNotNull(points.getMaxPackedValue());

        // bytes per dimension
        assertEquals(Integer.BYTES, points.getBytesPerDimension());

        // number of dimensions
        assertEquals(1, points.getNumIndexDimensions());

        // walk the trees: we should see stuff in fieldA
        AtomicBoolean sawDoc = new AtomicBoolean(false);
        points.intersect(new IntersectVisitor() {
            @Override
            public void visit(int docID) throws IOException {
                throw new IllegalStateException("should not get here");
            }

            @Override
            public void visit(int docID, byte[] packedValue) throws IOException {
                sawDoc.set(true);
            }

            @Override
            public Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
                return Relation.CELL_CROSSES_QUERY;
            }
        });
        assertTrue(sawDoc.get());

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testKnnVectors() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        Document doc = new Document();
        doc.add(new KnnFloatVectorField("fieldA", new float[] { 0.1f, 0.2f, 0.3f }));
        doc.add(new KnnFloatVectorField("fieldB", new float[] { 3.0f, 2.0f, 1.0f }));
        iw.addDocument(doc);

        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );
        LeafReader leafReader = ir.leaves().get(0).reader();

        // Check that fieldA behaves as normal
        FloatVectorValues vectorValues = leafReader.getFloatVectorValues("fieldA");
        assertEquals(3, vectorValues.dimension());
        assertEquals(1, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        assertEquals(0, iterator.nextDoc());
        assertNotNull(vectorValues.vectorValue(iterator.index()));

        TopDocs topDocs = leafReader.searchNearestVectors(
            "fieldA",
            new float[] { 1.0f, 1.0f, 1.0f },
            5,
            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
            Integer.MAX_VALUE
        );
        assertNotNull(topDocs);
        assertEquals(1, topDocs.scoreDocs.length);

        // Check that we can't see fieldB
        assertNull(leafReader.getFloatVectorValues("fieldB"));
        topDocs = leafReader.searchNearestVectors(
            "fieldB",
            new float[] { 1.0f, 1.0f, 1.0f },
            5,
            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
            Integer.MAX_VALUE
        );
        assertEquals(0, topDocs.totalHits.value());
        assertEquals(0, topDocs.scoreDocs.length);

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testKnnByteVectors() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        Document doc = new Document();
        doc.add(new KnnByteVectorField("fieldA", new byte[] { 1, 2, 3 }));
        doc.add(new KnnByteVectorField("fieldB", new byte[] { 3, 2, 1 }));
        iw.addDocument(doc);

        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );
        LeafReader leafReader = ir.leaves().get(0).reader();

        // Check that fieldA behaves as normal
        ByteVectorValues vectorValues = leafReader.getByteVectorValues("fieldA");
        assertEquals(3, vectorValues.dimension());
        assertEquals(1, vectorValues.size());
        KnnVectorValues.DocIndexIterator iterator = vectorValues.iterator();
        assertEquals(0, iterator.nextDoc());
        assertNotNull(vectorValues.vectorValue(iterator.index()));

        TopDocs topDocs = leafReader.searchNearestVectors(
            "fieldA",
            new byte[] { 1, 1, 1 },
            5,
            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
            Integer.MAX_VALUE
        );
        assertNotNull(topDocs);
        assertEquals(1, topDocs.scoreDocs.length);

        // Check that we can't see fieldB
        assertNull(leafReader.getByteVectorValues("fieldB"));
        topDocs = leafReader.searchNearestVectors(
            "fieldB",
            new byte[] { 1, 1, 1 },
            5,
            AcceptDocs.fromLiveDocs(leafReader.getLiveDocs(), leafReader.maxDoc()),
            Integer.MAX_VALUE
        );
        assertEquals(0, topDocs.totalHits.value());
        assertEquals(0, topDocs.scoreDocs.length);

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (string)
     */
    public void testStoredFieldsString() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", "testA"));
        doc.add(new StoredField("fieldB", "testB"));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals("testA", d2.get("fieldA"));
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (binary)
     */
    public void testStoredFieldsBinary() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", new BytesRef("testA")));
        doc.add(new StoredField("fieldB", new BytesRef("testB")));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals(new BytesRef("testA"), d2.getBinaryValue("fieldA"));
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (int)
     */
    public void testStoredFieldsInt() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", 1));
        doc.add(new StoredField("fieldB", 2));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals(1, d2.getField("fieldA").numericValue());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (long)
     */
    public void testStoredFieldsLong() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", 1L));
        doc.add(new StoredField("fieldB", 2L));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals(1L, d2.getField("fieldA").numericValue());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (float)
     */
    public void testStoredFieldsFloat() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", 1F));
        doc.add(new StoredField("fieldB", 2F));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals(1F, d2.getField("fieldA").numericValue());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two stored fields (double)
     */
    public void testStoredFieldsDouble() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StoredField("fieldA", 1D));
        doc.add(new StoredField("fieldB", 2D));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals(1D, d2.getField("fieldA").numericValue());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two vector fields
     */
    public void testVectors() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        FieldType ft = new FieldType(StringField.TYPE_NOT_STORED);
        ft.setStoreTermVectors(true);
        doc.add(new Field("fieldA", "testA", ft));
        doc.add(new Field("fieldB", "testB", ft));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        Fields vectors = ir.termVectors().get(0);
        Set<String> seenFields = new HashSet<>();
        for (String field : vectors) {
            seenFields.add(field);
        }
        assertEquals(Collections.singleton("fieldA"), seenFields);

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two text fields
     */
    public void testNorms() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random()));
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new TextField("fieldA", "test", Field.Store.NO));
        doc.add(new TextField("fieldB", "test", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        assertNotNull(segmentReader.getNormValues("fieldA"));
        assertNull(segmentReader.getNormValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two numeric dv fields
     */
    public void testNumericDocValues() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new NumericDocValuesField("fieldA", 1));
        doc.add(new NumericDocValuesField("fieldB", 2));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        NumericDocValues values = segmentReader.getNumericDocValues("fieldA");
        assertNotNull(values);
        assertTrue(values.advanceExact(0));
        assertEquals(1, values.longValue());
        assertNull(segmentReader.getNumericDocValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two binary dv fields
     */
    public void testBinaryDocValues() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new BinaryDocValuesField("fieldA", new BytesRef("testA")));
        doc.add(new BinaryDocValuesField("fieldB", new BytesRef("testB")));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        BinaryDocValues values = segmentReader.getBinaryDocValues("fieldA");
        assertNotNull(values);
        assertTrue(values.advanceExact(0));
        assertEquals(new BytesRef("testA"), values.binaryValue());
        assertNull(segmentReader.getBinaryDocValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two sorted dv fields
     */
    public void testSortedDocValues() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new SortedDocValuesField("fieldA", new BytesRef("testA")));
        doc.add(new SortedDocValuesField("fieldB", new BytesRef("testB")));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        SortedDocValues values = segmentReader.getSortedDocValues("fieldA");
        assertNotNull(values);
        assertTrue(values.advanceExact(0));
        assertEquals(new BytesRef("testA"), values.lookupOrd(values.ordValue()));
        assertNull(segmentReader.getSortedDocValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two sortedset dv fields
     */
    public void testSortedSetDocValues() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new SortedSetDocValuesField("fieldA", new BytesRef("testA")));
        doc.add(new SortedSetDocValuesField("fieldB", new BytesRef("testB")));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        SortedSetDocValues dv = segmentReader.getSortedSetDocValues("fieldA");
        assertNotNull(dv);
        assertTrue(dv.advanceExact(0));
        assertEquals(0, dv.nextOrd());
        assertEquals(new BytesRef("testA"), dv.lookupOrd(0));
        assertNull(segmentReader.getSortedSetDocValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering two sortednumeric dv fields
     */
    public void testSortedNumericDocValues() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new SortedNumericDocValuesField("fieldA", 1));
        doc.add(new SortedNumericDocValuesField("fieldB", 2));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        SortedNumericDocValues dv = segmentReader.getSortedNumericDocValues("fieldA");
        assertNotNull(dv);
        assertTrue(dv.advanceExact(0));
        assertEquals(1, dv.docValueCount());
        assertEquals(1, dv.nextValue());
        assertNull(segmentReader.getSortedNumericDocValues("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test we have correct fieldinfos metadata
     */
    public void testFieldInfos() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        FieldInfos infos = segmentReader.getFieldInfos();
        assertEquals(1, infos.size());
        assertNotNull(infos.fieldInfo("fieldA"));
        assertNull(infos.fieldInfo("fieldB"));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testDocValuesSkippersMatchUnderlyingReader() throws Exception {
        final List<String> fields = List.of("num_dense", "num_sparse", "ord_dense", "ord_sparse", "no_skipper");
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                for (int i = 0, numDocs = randomIntBetween(2, 100); i < numDocs; i++) {
                    Document doc = new Document();
                    for (int v = 0, values = i == 0 ? 2 : randomIntBetween(1, 3); v < values; v++) {
                        doc.add(SortedNumericDocValuesField.indexedField("num_dense", randomLongBetween(-1000, 1000)));
                        doc.add(SortedSetDocValuesField.indexedField("ord_dense", new BytesRef(randomAlphaOfLength(3))));
                    }
                    if (i == 0 || (i != 1 && randomBoolean())) {
                        doc.add(SortedNumericDocValuesField.indexedField("num_sparse", randomLong()));
                        doc.add(SortedDocValuesField.indexedField("ord_sparse", new BytesRef(randomAlphaOfLength(3))));
                    }
                    doc.add(new SortedNumericDocValuesField("no_skipper", randomLong()));
                    iw.addDocument(doc);
                }
                iw.forceMerge(1);
            }
            final List<String> granted = randomSubsetOf(fields);
            final List<String> denied = fields.stream().filter(field -> granted.contains(field) == false).toList();
            for (List<String> grant : List.of(granted, denied)) {
                try (
                    DirectoryReader unfilteredReader = DirectoryReader.open(dir);
                    DirectoryReader filteredReader = wrapWithGrantedFields(dir, grant)
                ) {
                    final LeafReader unfiltered = getOnlyLeafReader(unfilteredReader);
                    final LeafReader filtered = getOnlyLeafReader(filteredReader);
                    for (String field : fields) {
                        assertThat(field, unfiltered.getDocValuesSkipper(field) == null, equalTo(field.equals("no_skipper")));
                        if (grant.contains(field)) {
                            assertThat(field, skipperStats(filtered, field), equalTo(skipperStats(unfiltered, field)));
                            assertThat(field, docValues(filtered, field), equalTo(docValues(unfiltered, field)));
                        } else {
                            assertNull(field, filtered.getDocValuesSkipper(field));
                            assertNull(field, filtered.getSortedNumericDocValues(field));
                            assertNull(field, filtered.getSortedDocValues(field));
                            assertNull(field, filtered.getSortedSetDocValues(field));
                        }
                    }
                    assertNull(unfiltered.getDocValuesSkipper("missing"));
                    assertNull(filtered.getDocValuesSkipper("missing"));
                }
            }
        }
    }

    public void testDocValuesSkippersAgreeWithFieldInfos() throws Exception {
        final List<String> fields = List.of("num", "ord", "no_skipper");
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                for (int i = 0, numDocs = randomIntBetween(1, 50); i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(SortedNumericDocValuesField.indexedField("num", randomLong()));
                    doc.add(SortedSetDocValuesField.indexedField("ord", new BytesRef(randomAlphaOfLength(3))));
                    doc.add(new SortedNumericDocValuesField("no_skipper", randomLong()));
                    iw.addDocument(doc);
                }
            }
            final List<String> granted = randomSubsetOf(fields);
            final List<String> denied = fields.stream().filter(field -> granted.contains(field) == false).toList();
            for (List<String> grant : List.of(granted, denied)) {
                try (DirectoryReader reader = wrapWithGrantedFields(dir, grant)) {
                    for (LeafReaderContext context : reader.leaves()) {
                        final LeafReader leaf = new AssertingLeafReader(context.reader());
                        for (String field : fields) {
                            assertThat(
                                field,
                                leaf.getDocValuesSkipper(field) != null,
                                equalTo(grant.contains(field) && field.equals("no_skipper") == false)
                            );
                        }
                    }
                }
            }
        }
    }

    private static DirectoryReader wrapWithGrantedFields(Directory dir, List<String> granted) throws IOException {
        return FieldSubsetReader.wrap(
            DirectoryReader.open(dir),
            new CharacterRunAutomaton(granted.isEmpty() ? Automata.makeEmpty() : Automatons.patterns(granted)),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            fieldName -> true
        );
    }

    private static List<Long> skipperStats(LeafReader reader, String field) throws IOException {
        final DocValuesSkipper skipper = reader.getDocValuesSkipper(field);
        if (skipper == null) {
            return null;
        }
        return List.of((long) skipper.docCount(), skipper.minValue(), skipper.maxValue(), (long) skipper.maxValueCount());
    }

    private static List<String> docValues(LeafReader reader, String field) throws IOException {
        final List<String> values = new ArrayList<>();
        if (field.startsWith("ord_")) {
            final SortedSetDocValues dv = DocValues.getSortedSet(reader, field);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                for (int i = 0; i < dv.docValueCount(); i++) {
                    values.add(doc + ":" + dv.lookupOrd(dv.nextOrd()).utf8ToString());
                }
            }
        } else {
            final SortedNumericDocValues dv = DocValues.getSortedNumeric(reader, field);
            for (int doc = dv.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = dv.nextDoc()) {
                for (int i = 0; i < dv.docValueCount(); i++) {
                    values.add(doc + ":" + dv.nextValue());
                }
            }
        }
        return values;
    }

    public void testDocValuesSkipperOfHiddenField() throws Exception {
        final int numDocs = randomIntBetween(16, 32);
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(SortedNumericDocValuesField.indexedField("hidden", randomLong()));
                    doc.add(SortedNumericDocValuesField.indexedField("granted", randomLong()));
                    iw.addDocument(doc);
                }
            }
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(dir),
                    new CharacterRunAutomaton(Automata.makeString("granted")),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                    fieldName -> true
                )
            ) {
                IndexSearcher searcher = new IndexSearcher(reader);
                assertThat(
                    searcher.count(SortedNumericDocValuesField.newSlowRangeQuery("hidden", Long.MIN_VALUE, Long.MAX_VALUE)),
                    equalTo(0)
                );
                assertThat(
                    searcher.count(SortedNumericDocValuesField.newSlowRangeQuery("granted", Long.MIN_VALUE, Long.MAX_VALUE)),
                    equalTo(numDocs)
                );

                LeafReader leaf = getOnlyLeafReader(reader);
                SortedNumericLongValues hidden = SortedNumericLongValues.getLongValues("hidden", leaf);
                assertFalse(hidden.advanceExact(0));
                SortedNumericLongValues granted = SortedNumericLongValues.getLongValues("granted", leaf);
                assertTrue(granted.advanceExact(0));

                assertNull(leaf.getDocValuesSkipper("hidden"));
                assertNotNull(leaf.getDocValuesSkipper("granted"));
            }
        }
    }

    /**
     * test special handling for _source field.
     */
    public void testSourceFilteringIntegration() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "testA", Field.Store.NO));
        doc.add(new StringField("fieldB", "testB", Field.Store.NO));
        byte bytes[] = "{\"fieldA\":\"testA\", \"fieldB\":\"testB\"}".getBytes(StandardCharsets.UTF_8);
        doc.add(new StoredField(SourceFieldMapper.NAME, bytes, 0, bytes.length));
        iw.addDocument(doc);

        // open reader
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", SourceFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> true
        );

        // see only one field
        {
            Document d2 = ir.storedFields().document(0);
            assertEquals(1, d2.getFields().size());
            assertEquals("{\"fieldA\":\"testA\"}", d2.getBinaryValue(SourceFieldMapper.NAME).utf8ToString());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testIgnoredSourceFilteringIntegration() throws Exception {
        IndexVersion indexVersion = randomBoolean() ? getVersion() : IndexVersions.MATCH_ONLY_TEXT_STORED_AS_BYTES;
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .put("index.mapping.source.mode", "synthetic")
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
        })).documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("fieldA", "testA");
                b.field("fieldB", "testB");
                b.startObject("obj").field("fieldC", "testC").endObject();
                b.startArray("arr").startObject().field("fieldD", "testD").endObject().endArray();
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            {
                Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", IgnoredSourceFieldMapper.NAME));
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("{\"fieldA\":\"testA\"}", syntheticSource);
                }
            }

            {
                Automaton automaton = Operations.minus(
                    Automata.makeAnyString(),
                    Automatons.patterns("fieldA"),
                    Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
                );
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("""
                        {"arr":[{"fieldD":"testD"}],"fieldB":"testB","obj":{"fieldC":"testC"}}""", syntheticSource);
                }
            }

            {
                Automaton automaton = Automatons.patterns(Arrays.asList("obj.fieldC", IgnoredSourceFieldMapper.NAME));
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("""
                        {"obj":{"fieldC":"testC"}}""", syntheticSource);
                }
            }

            {
                Automaton automaton = Operations.minus(
                    Automata.makeAnyString(),
                    Automatons.patterns("obj.fieldC"),
                    Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
                );
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("""
                        {"arr":[{"fieldD":"testD"}],"fieldA":"testA","fieldB":"testB"}""", syntheticSource);
                }
            }

            {
                Automaton automaton = Automatons.patterns(Arrays.asList("arr.fieldD", IgnoredSourceFieldMapper.NAME));
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("""
                        {"arr":[{"fieldD":"testD"}]}""", syntheticSource);
                }
            }

            {
                Automaton automaton = Operations.minus(
                    Automata.makeAnyString(),
                    Automatons.patterns("arr.fieldD"),
                    Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
                );
                try (
                    DirectoryReader indexReader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        new CharacterRunAutomaton(automaton),
                        IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                        (fieldName) -> true
                    )
                ) {
                    String syntheticSource = syntheticSource(mapper, indexReader, doc.docs().size() - 1);
                    assertEquals("""
                        {"arr":[{}],"fieldA":"testA","fieldB":"testB","obj":{"fieldC":"testC"}}""", syntheticSource);
                }
            }
        }
    }

    /**
     * Same shape as {@link #testIgnoredSourceFilteringIntegration()}, but on an index that stores _ignored_source in binary doc values
     * (logsdb / time-series doc values format) with the SeparateCount framing, and using an FLS automaton built the way roles actually
     * build it ({@link FieldPermissions#buildPermittedFieldsAutomaton}), which unions in the "_*" metadata automaton and therefore also
     * exposes the "_ignored_source.counts" companion field to the reader.
     */
    public void testIgnoredSourceDocValuesFilteringIntegration() throws Exception {
        doTestIgnoredSourceDocValuesFilteringIntegration(1);
    }

    public void testIgnoredSourceDocValuesFilteringIntegrationMultiValue() throws Exception {
        doTestIgnoredSourceDocValuesFilteringIntegration(2);
    }

    /**
     * Nine surviving entries, so the bogus value length read off the blob (9) is large enough that decode() reaches substring() rather
     * than failing earlier in the String constructor. Reproduces the exact reported signature "Range [0, 1552) out of bounds for length 5".
     */
    public void testIgnoredSourceDocValuesFilteringIntegrationManyValues() throws Exception {
        doTestIgnoredSourceDocValuesFilteringIntegration(9);
    }

    private void doTestIgnoredSourceDocValuesFilteringIntegration(int survivingCount) throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        assertTrue(indexVersion.onOrAfter(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES));
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings);
        assertEquals(IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE, format);

        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
        })).documentMapper();

        // A role that grants everything except one field, exactly like the reported "logs-* minus dns.question.*" role.
        var filter = new CharacterRunAutomaton(
            FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "excluded" })
        );

        // survivingCount == 1: .counts says 1, so the reader takes the count==1 "the whole blob is the value" fast path.
        // survivingCount > 1: the reader takes the multi-value length-prefixed path and misreads the leading count vInt as a length.
        // The first entry is always "fieldA": "testA", i.e. a 16-byte singular blob (4 header + 6 name + 6 encoded value).
        StringBuilder expected = new StringBuilder("{");
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("fieldA", "testA");
                for (int i = 1; i < survivingCount; i++) {
                    b.field("field" + (char) ('A' + i), "test" + (char) ('A' + i));
                }
                if (survivingCount > 1) {
                    b.field("excluded", "secret");
                }
            }));
            for (int i = 0; i < survivingCount; i++) {
                char suffix = (char) ('A' + i);
                expected.append(i == 0 ? "" : ",").append("\"field").append(suffix).append("\":\"test").append(suffix).append('"');
            }
            expected.append('}');
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    format,
                    (fieldName) -> true
                )
            ) {
                assertEquals(expected.toString(), syntheticSource(mapper, indexReader, doc.docs().size() - 1));
            }
        }
    }

    /**
     * A grant-only FLS role that names specific fields but does NOT include {@code _ignored_source} must still return values for those
     * fields when their values are stored in {@code _ignored_source} (e.g. dynamically-mapped text fields in a logsdb index). Before
     * the fix, hiding the binary doc values field by name caused the synthetic-source loader to see an empty iterator, silently
     * dropping every value stored only in {@code _ignored_source}.
     */
    public void testIgnoredSourceCountsExposeNoDocValuesSkipper() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
        })).documentMapper();
        String counts = IgnoredSourceFieldMapper.NAME + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            for (int i = 0, numDocs = randomIntBetween(1, 8); i < numDocs; i++) {
                int fields = randomIntBetween(1, 4);
                ParsedDocument doc = mapper.parse(source(b -> {
                    for (int f = 0; f < fields; f++) {
                        b.field("field" + f, "value" + f);
                    }
                }));
                doc.updateSeqID(i, 0);
                doc.version().setLongValue(0);
                iw.addDocuments(doc.docs());
            }
            iw.close();
            try (DirectoryReader unfiltered = DirectoryReader.open(directory)) {
                for (LeafReaderContext context : unfiltered.leaves()) {
                    assertNotNull(context.reader().getDocValuesSkipper(counts));
                }
            }
            var filter = new CharacterRunAutomaton(
                FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "field0" })
            );
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                    fieldName -> true
                )
            ) {
                for (LeafReaderContext context : reader.leaves()) {
                    assertNull(context.reader().getNumericDocValues(counts));
                    assertNull(context.reader().getDocValuesSkipper(counts));
                }
            }
        }
    }

    public void testIgnoredSourceDocValuesGrantOnlyFLSDoesNotDropFieldValues() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        assertTrue(indexVersion.onOrAfter(IndexVersions.DEPRECATE_INTEGRATED_COUNTS_BINARY_DOC_VALUES));
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        assertEquals(
            IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE,
            IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings)
        );

        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
        })).documentMapper();

        // Grant-only role: grants fieldA but NOT _ignored_source. With the bug, _ignored_source was completely hidden,
        // making the loader see an empty iterator and silently drop fieldA's value.
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "fieldA" }, null));

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("fieldA", "valueA");
                b.field("fieldB", "valueB");  // must be filtered out by FLS
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                    (fieldName) -> true
                )
            ) {
                assertEquals("{\"fieldA\":\"valueA\"}", syntheticSource(mapper, indexReader, doc.docs().size() - 1));
            }
        }
    }

    /**
     * A columnar index keeps the fields its mapping does not declare in the {@code _unmapped} field, which is always granted as a field
     * whose name starts with {@code _}. Each unmapped field it holds is filtered on its own name: a role that excludes some of them
     * hides those, nulls and arrays included, and keeps the others.
     */
    public void testUnmappedFieldsKeepOnlyGrantedFields() throws Exception {
        var filter = new CharacterRunAutomaton(
            FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "k", "obj.hidden" })
        );
        for (Map.Entry<IndexVersion, Boolean> dropsNulls : unmappedDropsNullsByVersion().entrySet()) {
            String version = dropsNulls.getKey().toString();
            List<Map<String, Object>> sources = unmappedFieldsSources(filter, dropsNulls.getKey());
            List<String> arr = dropsNulls.getValue() ? List.of("1", "3") : Arrays.asList("1", null, "3");
            assertThat(version, sources.get(0), equalTo(Map.of("name", "a", "visible", "v", "obj.shown", "s", "arr", arr)));
            assertThat(version, sources.get(1), equalTo(Map.of("name", "b")));
            assertThat(version, sources.get(2), equalTo(Map.of("visible", "w")));
        }
    }

    /** A role that grants some fields by name keeps the unmapped fields it grants, and only those. */
    public void testUnmappedFieldsGrantOnly() throws Exception {
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "visible", "obj.*" }, null));
        List<Map<String, Object>> sources = unmappedFieldsSources(filter);
        assertThat(sources.get(0), equalTo(Map.of("visible", "v", "obj.hidden", "h", "obj.shown", "s")));
        assertThat(sources.get(1), equalTo(Map.of()));
        assertThat(sources.get(2), equalTo(Map.of("visible", "w")));
    }

    /**
     * The doc values of the {@code _unmapped} field and their {@code .counts} skip the documents that hold no granted unmapped field,
     * and count only the granted slots of the others.
     */
    public void testUnmappedFieldsIterateOverGrantedDocuments() throws Exception {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "k" }));
        for (Map.Entry<IndexVersion, Boolean> dropsNulls : unmappedDropsNullsByVersion().entrySet()) {
            DocumentMapper mapper = unmappedFieldsMapper(dropsNulls.getKey());
            try (Directory directory = newDirectory()) {
                indexUnmappedFields(mapper, directory);
                try (DirectoryReader reader = wrapUnmappedFields(directory, filter)) {
                    LeafReader leaf = getOnlyLeafReader(reader);
                    String keyed = FlattenedFieldMapper.UNMAPPED_SINK_NAME + FlattenedFieldMapper.KEYED_FIELD_SUFFIX;
                    BinaryDocValues slots = leaf.getBinaryDocValues(keyed);
                    // the synthetic source loader skips the slots of the other fields as it decodes them
                    assertThat(slots, instanceOf(KeyFilteredSlots.class));
                    assertThat(slots.nextDoc(), equalTo(0));
                    List<String> firstDocKeys = firstUnmappedDocGrantedSlotKeys(dropsNulls.getValue());
                    assertThat(slotKeys(slots.binaryValue(), firstDocKeys.size()), equalTo(firstDocKeys));
                    assertThat(slots.nextDoc(), equalTo(2));
                    assertThat(slotKeys(slots.binaryValue(), 1), equalTo(List.of("visible")));
                    assertThat(slots.nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                    NumericDocValues counts = leaf.getNumericDocValues(
                        keyed + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX
                    );
                    assertThat(counts.advance(1), equalTo(2));
                    assertThat(counts.longValue(), equalTo(1L));
                    counts = leaf.getNumericDocValues(keyed + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX);
                    assertTrue(counts.advanceExact(0));
                    assertThat(counts.longValue(), equalTo((long) firstDocKeys.size()));
                    assertFalse(counts.advanceExact(1));
                }
            }
        }
    }

    /**
     * ES|QL loads an unmapped field from the {@code _unmapped} field as the key of its name there. A hidden field loads as null without
     * reading any document, and a granted one is read from the slots as they are stored, sorted and deduplicated.
     */
    public void testUnmappedFieldsBlockLoader() throws Exception {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "k" }));
        String secret = randomAlphanumericOfLength(8);
        String first = randomAlphanumericOfLength(8);
        String second = randomValueOtherThan(first, () -> randomAlphanumericOfLength(8));
        String only = randomAlphanumericOfLength(8);
        DocumentMapper mapper = unmappedFieldsMapper();
        try (Directory directory = newDirectory()) {
            indexUnmappedFields(
                mapper,
                directory,
                List.of(
                    b -> b.field("k", secret).array("visible", second, first, second),
                    b -> b.field("k", secret),
                    b -> b.field("visible", only)
                )
            );
            try (DirectoryReader reader = wrapUnmappedFields(directory, filter)) {
                LeafReaderContext leaf = reader.leaves().get(0);
                assertThat(
                    sinkKeyLoader(mapper, "k").columnAtATimeReader(leaf).apply(newLimitedBreaker(ByteSizeValue.ofMb(1))),
                    sameInstance(ConstantNull.COLUMN_READER)
                );
                try (
                    BlockLoader.ColumnAtATimeReader visible = sinkKeyLoader(mapper, "visible").columnAtATimeReader(leaf)
                        .apply(newLimitedBreaker(ByteSizeValue.ofMb(1)))
                ) {
                    TestBlock block = (TestBlock) visible.read(TestBlock.factory(), TestBlock.docs(0, 1, 2), 0, false);
                    assertThat(block.get(0), equalTo(Stream.of(first, second).sorted().map(BytesRef::new).toList()));
                    assertNull(block.get(1));
                    assertThat(block.get(2), equalTo(new BytesRef(only)));
                }
            }
        }
    }

    /**
     * Unmapped fields inside a nested object are kept in the {@code _unmapped} field of the nested document, under their full path,
     * and are filtered on that path like the fields at the root.
     */
    public void testUnmappedFieldsInsideNestedObjects() throws Exception {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, topMapping(b -> {
            b.field("dynamic", "flattened");
            b.startObject("properties");
            b.startObject("n").field("type", "nested");
            b.startObject("properties").startObject("k").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject();
        })).documentMapper();
        var filter = new CharacterRunAutomaton(
            FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "n.secret", "top_secret" })
        );
        try (Directory directory = newDirectory()) {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startArray("n");
                b.startObject().field("k", "a").field("secret", "s1").field("u", "u1").endObject();
                b.startObject().field("secret", "s2").endObject();
                b.endArray();
                b.field("top_secret", "t").field("top", "o");
            }));
            IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
            try (IndexWriter iw = new IndexWriter(directory, config)) {
                doc.updateSeqID(0, 0);
                doc.version().setLongValue(0);
                iw.addDocuments(doc.docs());
                iw.forceMerge(1);
            }
            try (DirectoryReader reader = wrapUnmappedFields(directory, filter)) {
                assertEquals(
                    "{\"n\":[{\"k\":\"a\",\"u\":\"u1\"},{}],\"top\":\"o\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
        }
    }

    public void testUnmappedFieldsCountsExposeNoDocValuesSkipper() throws Exception {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "k" }));
        String counts = FlattenedFieldMapper.UNMAPPED_SINK_NAME + FlattenedFieldMapper.KEYED_FIELD_SUFFIX
            + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        for (Map.Entry<IndexVersion, Boolean> dropsNulls : unmappedDropsNullsByVersion().entrySet()) {
            DocumentMapper mapper = unmappedFieldsMapper(dropsNulls.getKey());
            try (Directory directory = newDirectory()) {
                indexUnmappedFields(mapper, directory);
                try (DirectoryReader unfiltered = DirectoryReader.open(directory)) {
                    assertNotNull(getOnlyLeafReader(unfiltered).getDocValuesSkipper(counts));
                }
                try (DirectoryReader reader = wrapUnmappedFields(directory, filter)) {
                    LeafReader leaf = getOnlyLeafReader(reader);
                    NumericDocValues granted = leaf.getNumericDocValues(counts);
                    assertThat(granted.nextDoc(), equalTo(0));
                    assertThat(granted.longValue(), equalTo((long) firstUnmappedDocGrantedSlotKeys(dropsNulls.getValue()).size()));
                    assertThat(granted.nextDoc(), equalTo(2));
                    assertThat(granted.nextDoc(), equalTo(DocIdSetIterator.NO_MORE_DOCS));
                    assertNull(leaf.getDocValuesSkipper(counts));
                }
            }
        }
    }

    /**
     * A columnar_stored index keeps the whole {@code _source} of a document in one {@code _ignored_source} entry named {@code _source}.
     * That name is not a field path and, starting with {@code _}, is always granted, so filtering the entry under it would hand out every
     * field of the document. The fields it holds have to be filtered on their own paths instead.
     */
    public void testColumnarStoredSourceKeepsOnlyGrantedFields() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
            // Without the time series doc values format the whole-document entry is a stored field rather than a binary doc value.
            .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), randomBoolean())
            .build();
        MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("name").field("type", "keyword").endObject();
            b.startObject("secret").field("type", "keyword").endObject();
        }));
        String name = randomAlphanumericOfLength(8);
        try (Directory directory = newDirectory()) {
            ParsedDocument doc = mapperService.documentMapper()
                .parse(source(b -> b.field("name", name).field("secret", randomAlphanumericOfLength(8))));
            try (IndexWriter iw = new IndexWriter(directory, new IndexWriterConfig())) {
                doc.updateSeqID(0, 0);
                doc.version().setLongValue(0);
                iw.addDocument(doc.rootDoc());
            }

            String[] denied = new String[] { "secret" };
            assertThat(columnarStoredSource(mapperService, directory, 0, new String[] { "*" }, denied), equalTo(Map.of("name", name)));
            // Nothing granted is in the document, which still reads as an empty source rather than failing on a missing entry.
            assertThat(columnarStoredSource(mapperService, directory, 0, new String[] { "missing" }, null), equalTo(Map.of()));
        }
    }

    private static Map<String, Object> columnarStoredSource(
        MapperService mapperService,
        Directory directory,
        int docId,
        String[] granted,
        String[] denied
    ) throws IOException {
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(granted, denied));
        try (
            DirectoryReader reader = FieldSubsetReader.wrap(
                wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                filter,
                mapperService.mappingLookup().getMapping().ignoredSourceFormat(),
                fieldName -> mapperService.fieldType(fieldName) != null
            )
        ) {
            var provider = SourceProvider.fromLookup(mapperService.mappingLookup(), null, SourceFieldMetrics.NOOP, null);
            return provider.getSource(getOnlyLeafReader(reader).getContext(), docId).source();
        }
    }

    private List<Map<String, Object>> unmappedFieldsSources(CharacterRunAutomaton filter) throws IOException {
        return unmappedFieldsSources(filter, IndexVersion.current());
    }

    private List<Map<String, Object>> unmappedFieldsSources(CharacterRunAutomaton filter, IndexVersion version) throws IOException {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        DocumentMapper mapper = unmappedFieldsMapper(version);
        try (Directory directory = newDirectory()) {
            indexUnmappedFields(mapper, directory);
            try (DirectoryReader reader = wrapUnmappedFields(directory, filter)) {
                List<Map<String, Object>> sources = new ArrayList<>();
                for (int doc = 0; doc < 3; doc++) {
                    sources.add(XContentHelper.convertToMap(JsonXContent.jsonXContent, syntheticSource(mapper, reader, doc), false));
                }
                return sources;
            }
        }
    }

    private static BlockLoader sinkKeyLoader(DocumentMapper mapper, String name) {
        return UnmappedSinkFieldMapper.unmappedFieldType(mapper.mappers(), name).blockLoader(new DummyBlockLoaderContext("test"));
    }

    private DocumentMapper unmappedFieldsMapper() throws IOException {
        return unmappedFieldsMapper(IndexVersion.current());
    }

    private DocumentMapper unmappedFieldsMapper(IndexVersion version) throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        return createMapperService(version, settings, topMapping(b -> {
            b.field("dynamic", "flattened");
            b.startObject("properties").startObject("name").field("type", "keyword").endObject().endObject();
        })).documentMapper();
    }

    /** The keys of the {@code count} slots of {@code slots}, in the order they are stored. */
    private static List<String> slotKeys(BytesRef slots, int count) throws IOException {
        var reader = new MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull.SlotReader();
        reader.reset(slots, count);
        List<String> keys = new ArrayList<>();
        while (reader.next()) {
            keys.add(reader.key());
        }
        return keys;
    }

    /**
     * The versions to create the unmapped fields index at, with whether it drops the null of {@code arr}: the newest version before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS} keeps a slot for it, which field-level security has to filter, and the current
     * one drops it.
     */
    private static Map<IndexVersion, Boolean> unmappedDropsNullsByVersion() {
        return Map.of(
            IndexVersion.current(),
            true,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS),
            false
        );
    }

    /** The keys of the granted slots of the first document of {@link #indexUnmappedFields}, in the order they are stored. */
    private static List<String> firstUnmappedDocGrantedSlotKeys(boolean dropsNulls) {
        return dropsNulls
            ? List.of("visible", "obj.hidden", "obj.shown", "arr", "arr")
            : List.of("visible", "obj.hidden", "obj.shown", "arr", "arr", "arr");
    }

    /** Three documents: unmapped fields of every shape, only the hidden field {@code k}, and only the field {@code visible}. */
    private void indexUnmappedFields(DocumentMapper mapper, Directory directory) throws IOException {
        indexUnmappedFields(mapper, directory, List.of(b -> {
            b.field("name", "a").field("k", "secret").field("visible", "v");
            b.startObject("obj").field("hidden", "h").field("shown", "s").endObject();
            b.startArray("arr").value("1").nullValue().value("3").endArray();
        }, b -> b.field("name", "b").field("k", "only"), b -> b.field("visible", "w")));
    }

    /** Indexes {@code documents} in one segment, in order. */
    private void indexUnmappedFields(
        DocumentMapper mapper,
        Directory directory,
        List<CheckedConsumer<XContentBuilder, IOException>> documents
    ) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
        try (IndexWriter iw = new IndexWriter(directory, config)) {
            for (int i = 0; i < documents.size(); i++) {
                ParsedDocument doc = mapper.parse(source(documents.get(i)));
                doc.updateSeqID(i, 0);
                doc.version().setLongValue(0);
                iw.addDocuments(doc.docs());
            }
            iw.forceMerge(1);
        }
    }

    private static DirectoryReader wrapUnmappedFields(Directory directory, CharacterRunAutomaton filter) throws IOException {
        return FieldSubsetReader.wrap(
            wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
            filter,
            IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE,
            fieldName -> true
        );
    }

    /**
     * The decoder that holds the decompressed blocks of {@code _ignored_source} sits behind the field-level-security wrapper, so the
     * wrapper has to pass on what the decoder reports it can allocate; callers such as ES|QL's fallback synthetic source reader use it to
     * account for it in their circuit breaker, and would otherwise see {@code 0} for every index with field-level security.
     * The index here is not written with the TSDB format, so a doc values wrapper that reports a known estimate stands in for the decoder.
     */
    public void testIgnoredSourceDocValuesPassOnTheDecodeEstimate() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        assertEquals(
            IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE,
            IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings)
        );
        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
        })).documentMapper();
        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "fieldA" }, null));
        long estimate = randomLongBetween(1, 1L << 30);

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("fieldA", "valueA");
                b.field("fieldB", "valueB");
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (
                DirectoryReader filtered = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(withIgnoredSourceDecodeEstimate(DirectoryReader.open(directory), estimate)),
                    filter,
                    IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings),
                    (fieldName) -> true
                )
            ) {
                var leaf = filtered.leaves().get(0).reader();
                assertEquals(
                    estimate,
                    MultiValuedSortableBinaryDocValues.fromMultiValued(leaf, IgnoredSourceFieldMapper.NAME).bytesToCharge()
                );
            }
            // Doc values that report nothing get the default estimate, so callers always have a
            // value.
            try (DirectoryReader plain = DirectoryReader.open(directory)) {
                assertEquals(
                    TrackingBinaryDocValues.ESTIMATED_SIZE,
                    MultiValuedSortableBinaryDocValues.fromMultiValued(plain.leaves().get(0).reader(), IgnoredSourceFieldMapper.NAME)
                        .bytesToCharge()
                );
            }
        }
    }

    /** Wraps {@code _ignored_source} doc values of every leaf so that they report {@code estimate} as their decode size. */
    private static DirectoryReader withIgnoredSourceDecodeEstimate(DirectoryReader reader, long estimate) throws IOException {
        return new FilterDirectoryReader(reader, new FilterDirectoryReader.SubReaderWrapper() {
            @Override
            public LeafReader wrap(LeafReader leaf) {
                return new FilterLeafReader(leaf) {
                    @Override
                    public BinaryDocValues getBinaryDocValues(String field) throws IOException {
                        BinaryDocValues values = super.getBinaryDocValues(field);
                        if (values == null || IgnoredSourceFieldMapper.NAME.equals(field) == false) {
                            return values;
                        }
                        return new DecodeEstimateBinaryDocValues(values, estimate);
                    }

                    @Override
                    public CacheHelper getCoreCacheHelper() {
                        return in.getCoreCacheHelper();
                    }

                    @Override
                    public CacheHelper getReaderCacheHelper() {
                        return in.getReaderCacheHelper();
                    }
                };
            }
        }) {
            @Override
            protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
                return withIgnoredSourceDecodeEstimate(in, estimate);
            }

            @Override
            public CacheHelper getReaderCacheHelper() {
                return in.getReaderCacheHelper();
            }
        };
    }

    private static final class DecodeEstimateBinaryDocValues extends BinaryDocValues implements BytesChargeable {
        private final BinaryDocValues delegate;
        private final long estimate;

        DecodeEstimateBinaryDocValues(BinaryDocValues delegate, long estimate) {
            this.delegate = delegate;
            this.estimate = estimate;
        }

        @Override
        public long bytesToCharge() {
            return estimate;
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
            return delegate.advanceExact(target);
        }

        @Override
        public BytesRef binaryValue() throws IOException {
            return delegate.binaryValue();
        }

        @Override
        public int docID() {
            return delegate.docID();
        }

        @Override
        public int nextDoc() throws IOException {
            return delegate.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            return delegate.advance(target);
        }

        @Override
        public long cost() {
            return delegate.cost();
        }
    }

    /**
     * A field-level-security role that filters out an array field must also hide that field's {@code .offsets} companion. Otherwise
     * synthetic source reconstruction reads the hidden field's offsets (which point at now-absent values) and takes the "all values are
     * null" branch, tripping an assertion (node crash with assertions enabled) or emitting an array of nulls in production.
     */
    public void testFilteredArrayFieldOffsetsAreHidden() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings);

        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("keep").field("type", "long").endObject();
            b.startObject("excluded").field("type", "long").endObject();
        })).documentMapper();

        var filter = new CharacterRunAutomaton(
            FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "excluded" })
        );

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.array("keep", 3, 1, 2);
                b.array("excluded", 30, 10, 20);
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    format,
                    (fieldName) -> mapper.mappers().getFieldType(fieldName) != null
                )
            ) {
                assertEquals("{\"keep\":[3,1,2]}", syntheticSource(mapper, indexReader, doc.docs().size() - 1));
            }
        }
    }

    /**
     * An array that holds only nulls writes the field's {@code .offsets} companion but nothing under the field itself, so a segment made
     * only of such documents has the companion without its parent. The companion must still follow the parent's FLS decision.
     */
    public void testOffsetsWithoutTheirFieldInTheSegment() throws Exception {
        String type = randomFrom("keyword", "long", "ip", "boolean");
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("keep").field("type", type).endObject();
            b.startObject("secret").field("type", type).endObject();
        })).documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startArray("keep").nullValue().endArray();
            b.startArray("secret").nullValue().nullValue().endArray();
        }));
        try (Directory directory = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(directory, new IndexWriterConfig())) {
                doc.updateSeqID(0, 0);
                doc.version().setLongValue(0);
                iw.addDocuments(doc.docs());
            }
            var deny = new CharacterRunAutomaton(
                FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "secret" })
            );
            var grant = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "keep" }, null));
            for (CharacterRunAutomaton filter : List.of(deny, grant)) {
                try (
                    DirectoryReader reader = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        filter,
                        mapper.mapping().ignoredSourceFormat(),
                        fieldName -> mapper.mappers().getFieldType(fieldName) != null
                    )
                ) {
                    assertEquals("{\"keep\":[null]}", syntheticSource(mapper, reader, doc.docs().size() - 1));
                }
            }
        }
    }

    /**
     * When a field survives an exact FLS grant, its {@code ._ignore_malformed} companion is re-mapped to the parent name so it survives
     * too, but the companion's own {@code .counts} field is not - an exact grant of {@code keep} matches {@code keep} but not
     * {@code keep._ignore_malformed.counts}, so the counts get dropped while the binary blob stays visible. The modern reader then decodes
     * a multi-valued blob as a single plain-binary value, corrupting synthetic source. Both malformed values must round-trip intact.
     */
    public void testFilteredIgnoreMalformedCountsFollowParent() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.mapping.synthetic_source_keep", "arrays")
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings);

        DocumentMapper mapper = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("keep").field("type", "long").field("ignore_malformed", true).endObject();
        })).documentMapper();

        var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "keep" }, null));

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> b.array("keep", "aa", "bb")));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    format,
                    (fieldName) -> mapper.mappers().getFieldType(fieldName) != null
                )
            ) {
                assertEquals("{\"keep\":[\"aa\",\"bb\"]}", syntheticSource(mapper, indexReader, doc.docs().size() - 1));
            }
        }
    }

    /**
     * Each stored-value fallback companion ({@code ._original}, {@code ._ignore_malformed}, {@code ._on_failure}) is written as binary doc
     * values with a sibling {@code .counts} field. When the parent survives an exact FLS grant, the binary blob and its {@code .counts}
     * must stay visible together; dropping the counts alone makes the reader mis-decode a multi-valued blob as a single value.
     */
    public void testFilteredCompanionCountsFollowParent() throws Exception {
        String counts = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        for (String suffix : List.of(
            TextFamilyFieldType.FALLBACK_FIELD_NAME_SUFFIX,
            IgnoreMalformedStoredValues.IGNORE_MALFORMED_FIELD_NAME_SUFFIX,
            OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX
        )) {
            try (Directory dir = newDirectory()) {
                try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                    Document doc = new Document();
                    String kept = randomAlphaOfLength(5);
                    String dropped = randomAlphaOfLength(6);
                    doc.add(new BinaryDocValuesField(kept + suffix, new BytesRef("v")));
                    doc.add(new NumericDocValuesField(kept + suffix + counts, 2));
                    doc.add(new BinaryDocValuesField(dropped + suffix, new BytesRef("v")));
                    doc.add(new NumericDocValuesField(dropped + suffix + counts, 2));
                    iw.addDocument(doc);

                    var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { kept }, null));
                    try (
                        DirectoryReader ir = FieldSubsetReader.wrap(
                            wrapInMockESDirectoryReader(DirectoryReader.open(iw)),
                            filter,
                            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                            (fieldName) -> false
                        )
                    ) {
                        LeafReader leaf = ir.leaves().get(0).reader();
                        // Granted field keeps both its companion binary and the companion's .counts sibling.
                        assertNotNull(suffix + " binary should follow its granted parent", leaf.getBinaryDocValues(kept + suffix));
                        assertNotNull(
                            suffix + " counts should follow its base companion",
                            leaf.getNumericDocValues(kept + suffix + counts)
                        );
                        // Ungranted field drops both.
                        assertNull(leaf.getBinaryDocValues(dropped + suffix));
                        assertNull(leaf.getNumericDocValues(dropped + suffix + counts));
                    }
                }
            }
        }
    }

    /**
     * A field that keeps array order inline writes only its {@code .counts} companion for an array that holds only nulls, so a segment
     * made only of such documents has the companion without its parent. The companion must still follow the parent's FLS decision.
     */
    public void testCountsWithoutTheirFieldInTheSegment() throws Exception {
        String counts = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                Document doc = new Document();
                doc.add(new NumericDocValuesField("keep" + counts, 1));
                doc.add(new NumericDocValuesField("secret" + counts, 2));
                iw.addDocument(doc);

                var deny = new CharacterRunAutomaton(
                    FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "secret" })
                );
                var grant = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "keep" }, null));
                for (CharacterRunAutomaton filter : List.of(deny, grant)) {
                    try (
                        DirectoryReader ir = FieldSubsetReader.wrap(
                            wrapInMockESDirectoryReader(DirectoryReader.open(iw)),
                            filter,
                            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                            fieldName -> fieldName.equals("keep") || fieldName.equals("secret")
                        )
                    ) {
                        LeafReader leaf = ir.leaves().get(0).reader();
                        assertNotNull(leaf.getNumericDocValues("keep" + counts));
                        assertNull(leaf.getNumericDocValues("secret" + counts));
                    }
                }
            }
        }
    }

    /**
     * A user-mapped field whose name happens to end like a companion's counts (".counts") must be filtered under its own name, never
     * truncated to a parent. The isMapped guard already covers this: a real mapped field reports isMapped == true, so the companion
     * re-mapping is skipped.
     */
    public void testMappedFieldEndingInCountsIsNotTruncated() throws Exception {
        String counts = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        String mapped = "keep" + IgnoreMalformedStoredValues.IGNORE_MALFORMED_FIELD_NAME_SUFFIX + counts;
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                Document doc = new Document();
                doc.add(new NumericDocValuesField(mapped, 2));
                iw.addDocument(doc);

                var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { mapped }, null));
                try (
                    DirectoryReader ir = FieldSubsetReader.wrap(
                        wrapInMockESDirectoryReader(DirectoryReader.open(iw)),
                        filter,
                        IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                        (fieldName) -> true
                    )
                ) {
                    LeafReader leaf = ir.leaves().get(0).reader();
                    assertNotNull("a mapped field ending in .counts must not be truncated", leaf.getNumericDocValues(mapped));
                }
            }
        }
    }

    /**
     * Every name under a flattened field resolves to a keyed field type, so the companions of a flattened field's mapped sub-field
     * ({@code f.host._ignore_malformed} and its {@code .counts}) look mapped too. They must still follow the sub-field's FLS decision,
     * or a role granting the sub-field loses its malformed values from synthetic source.
     */
    public void testFlattenedMappedSubFieldCompanionsFollowSubField() throws Exception {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings);

        MapperService mapperService = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("f").field("type", "flattened").startObject("properties");
            b.startObject("host").field("type", "long").field("ignore_malformed", true).endObject();
            b.endObject().endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startObject("f");
                b.array("host", "aa", "bb");
                b.endObject();
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            var grant = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "f", "f.host" }, null));
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    grant,
                    format,
                    SecurityIndexReaderWrapper.isMapped(mapperService.mappingLookup())
                )
            ) {
                assertEquals("{\"f\":{\"host\":[\"aa\",\"bb\"]}}", syntheticSource(mapper, indexReader, doc.docs().size() - 1));
            }
        }
    }

    /**
     * Every name under a flattened field resolves to a keyed field type, so the flattened field's own companions ({@code f._keyed.counts},
     * {@code f.offsets}) look mapped. They must still follow their parent's FLS decision: a role that grants {@code f} and
     * {@code f._keyed} but not {@code f._keyed.counts} would otherwise hide the counts, and the keyed doc values would be decoded in the
     * wrong layout, corrupting or failing synthetic source.
     */
    /**
     * The {@code .offsets} sidecar of a flattened field points into its keyed values, not into its root. A role that grants only the root
     * sees no keyed values, so it must not see the offsets either: otherwise synthetic source rebuilds the arrays with {@code null}s in
     * place of the hidden values.
     */
    public void testFlattenedOffsetsHiddenWithKeyedValues() throws Exception {
        String source = flattenedSyntheticSource(b -> {}, "exact", b -> b.array("tags", "web", "api"), "labels");
        assertEquals("{}", source);
    }

    /**
     * A role that grants the keys of a flattened field ({@code labels.*}) sees its keyed values, so it must see the {@code .offsets}
     * sidecar too. Otherwise synthetic source loses array order and duplicates.
     */
    public void testFlattenedOffsetsVisibleWithKeyedValues() throws Exception {
        CheckedConsumer<XContentBuilder, IOException> labels = b -> b.array("tags", "web", "api", "web");
        assertEquals("{\"labels\":{\"tags\":[\"web\",\"api\",\"web\"]}}", flattenedSyntheticSource(b -> {}, "exact", labels, "labels.*"));
    }

    /**
     * Values of a flattened field that trip {@code ignore_above} are kept in {@code <f>._keyed._ignored}, and its {@code .offsets} point
     * into them as well as into the keyed values. A role that grants the keyed values must see the ignored ones too, or synthetic source
     * drops them, or fails when the offsets point at a value it cannot see.
     */
    public void testFlattenedIgnoredValuesFollowKeyedValues() throws Exception {
        String preserveLeafArrays = randomFrom("lossy", "exact");
        CheckedConsumer<XContentBuilder, IOException> mapping = b -> b.field("ignore_above", 3);
        CheckedConsumer<XContentBuilder, IOException> labels = b -> b.array("key1", "aaaa", "b");
        assertEquals(
            flattenedSyntheticSource(mapping, preserveLeafArrays, labels, "*"),
            flattenedSyntheticSource(mapping, preserveLeafArrays, labels, "labels", "labels._keyed")
        );
    }

    /**
     * Indexes one document with a flattened field {@code labels} and returns its synthetic source as seen by a role granting
     * {@code grantedFields}. Randomly uses the time-series doc values format, which changes how the keyed and ignored values are stored.
     */
    private String flattenedSyntheticSource(
        CheckedConsumer<XContentBuilder, IOException> mappingParams,
        String preserveLeafArrays,
        CheckedConsumer<XContentBuilder, IOException> labels,
        String... grantedFields
    ) throws IOException {
        IndexVersion indexVersion = IndexVersion.current();
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", randomBoolean())
            .build();
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(createIndexSettings(indexVersion, mapperSettings));
        MapperService mapperService = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("labels").field("type", "flattened").field("preserve_leaf_arrays", preserveLeafArrays);
            mappingParams.accept(b);
            b.endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startObject("labels");
                labels.accept(b);
                b.endObject();
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            var filter = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(grantedFields, null));
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    filter,
                    format,
                    SecurityIndexReaderWrapper.isMapped(mapperService.mappingLookup())
                )
            ) {
                return syntheticSource(mapper, indexReader, doc.docs().size() - 1);
            }
        }
    }

    public void testFlattenedCompanionsFollowParent() throws Exception {
        String counts = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
        String keyed = "f" + FlattenedFieldMapper.KEYED_FIELD_SUFFIX;
        IndexVersion indexVersion = IndexVersion.current();
        // The time-series doc values format (as in logsdb) makes f._keyed binary doc values with a f._keyed.counts companion.
        Settings mapperSettings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();
        var indexSettings = createIndexSettings(indexVersion, mapperSettings);
        var format = IgnoredSourceFieldMapper.ignoredSourceFormat(indexSettings);
        String preserveLeafArrays = randomFrom("lossy", "exact");

        MapperService mapperService = createMapperService(indexVersion, mapperSettings, mapping(b -> {
            b.startObject("f").field("type", "flattened").field("preserve_leaf_arrays", preserveLeafArrays).endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startObject("f");
                b.field("key1", "value1");
                b.array("key2", "value3", "value2");
                b.field("key3", "value4");
                b.endObject();
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            String expected = "exact".equals(preserveLeafArrays)
                ? "{\"f\":{\"key1\":\"value1\",\"key2\":[\"value3\",\"value2\"],\"key3\":\"value4\"}}"
                : "{\"f\":{\"key1\":\"value1\",\"key2\":[\"value2\",\"value3\"],\"key3\":\"value4\"}}";
            var grant = new CharacterRunAutomaton(FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "f", keyed }, null));
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    grant,
                    format,
                    SecurityIndexReaderWrapper.isMapped(mapperService.mappingLookup())
                )
            ) {
                assertEquals(expected, syntheticSource(mapper, indexReader, doc.docs().size() - 1));
                LeafReader leaf = indexReader.leaves().get(0).reader();
                assertNotNull("counts should follow the keyed field", leaf.getNumericDocValues(keyed + counts));
            }

            var deny = new CharacterRunAutomaton(
                FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "f", keyed })
            );
            try (
                DirectoryReader indexReader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                    deny,
                    format,
                    SecurityIndexReaderWrapper.isMapped(mapperService.mappingLookup())
                )
            ) {
                for (FieldInfo fi : indexReader.leaves().get(0).reader().getFieldInfos()) {
                    assertFalse(fi.name + " should follow the denied flattened field", fi.name.startsWith("f."));
                }
            }
        }
    }

    public void testVisibilityOriginalFieldNames() throws Exception {
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
                Document doc = new Document();
                doc.add(new StoredField("a._original", new BytesRef("a")));
                doc.add(new StoredField("b._ignore_malformed", new BytesRef("b")));
                doc.add(new StoredField("c", new BytesRef("c")));
                iw.addDocument(doc);

                // Field a is mapped:

                var filter = new CharacterRunAutomaton(Automatons.patterns(List.of("a", "c")));
                try (
                    DirectoryReader ir = FieldSubsetReader.wrap(
                        DirectoryReader.open(iw),
                        filter,
                        IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                        (fieldName) -> false
                    )
                ) {

                    Document fields = ir.storedFields().document(0);
                    assertEquals(2, fields.getFields().size());
                    assertEquals(new BytesRef("a"), fields.getBinaryValue("a._original"));
                    assertEquals(new BytesRef("c"), fields.getBinaryValue("c"));
                }
                // Field a is not mapped:
                try (
                    DirectoryReader ir = FieldSubsetReader.wrap(
                        DirectoryReader.open(iw),
                        filter,
                        IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                        (fieldName) -> true
                    )
                ) {

                    Document fields = ir.storedFields().document(0);
                    assertEquals(1, fields.getFields().size());
                    assertNull(fields.getBinaryValue("a._original"));
                    assertEquals(new BytesRef("c"), fields.getBinaryValue("c"));
                }
                // Field b is mapped:
                filter = new CharacterRunAutomaton(Automatons.patterns(List.of("b", "c")));
                try (
                    DirectoryReader ir = FieldSubsetReader.wrap(
                        DirectoryReader.open(iw),
                        filter,
                        IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                        (fieldName) -> false
                    )
                ) {

                    Document fields = ir.storedFields().document(0);
                    assertEquals(2, fields.getFields().size());
                    assertEquals(new BytesRef("b"), fields.getBinaryValue("b._ignore_malformed"));
                    assertEquals(new BytesRef("c"), fields.getBinaryValue("c"));
                }
                // Field b is not mapped:
                try (
                    DirectoryReader ir = FieldSubsetReader.wrap(
                        DirectoryReader.open(iw),
                        filter,
                        IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                        (fieldName) -> true
                    )
                ) {

                    Document fields = ir.storedFields().document(0);
                    assertEquals(1, fields.getFields().size());
                    assertNull(fields.getBinaryValue("b._ignore_malformed"));
                    assertEquals(new BytesRef("c"), fields.getBinaryValue("c"));
                }
            }
        }
    }

    public void testSourceFiltering() {
        // include on top-level value
        Map<String, Object> map = new HashMap<>();
        map.put("foo", 3);
        map.put("bar", "baz");

        CharacterRunAutomaton include = new CharacterRunAutomaton(Automata.makeString("foo"));
        Map<String, Object> filtered = FieldSubsetReader.filter(map, include, 0);
        Map<String, Object> expected = new HashMap<>();
        expected.put("foo", 3);

        assertEquals(expected, filtered);

        // include on inner wildcard
        map = new HashMap<>();
        Map<String, Object> subMap = new HashMap<>();
        subMap.put("bar", 42);
        subMap.put("baz", 6);
        map.put("foo", subMap);
        map.put("bar", "baz");

        include = new CharacterRunAutomaton(Automatons.patterns("foo.*"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        expected.put("foo", subMap);

        assertEquals(expected, filtered);

        // include on leading wildcard
        include = new CharacterRunAutomaton(Automatons.patterns("*.bar"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        subMap = new HashMap<>();
        subMap.put("bar", 42);
        expected.put("foo", subMap);

        assertEquals(expected, filtered);

        // include on inner value
        include = new CharacterRunAutomaton(Automatons.patterns("foo.bar"));
        filtered = FieldSubsetReader.filter(map, include, 0);

        assertEquals(expected, filtered);

        // exclude on exact value
        include = new CharacterRunAutomaton(
            Operations.minus(Automata.makeAnyString(), Automatons.patterns("foo.bar"), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)
        );
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        expected.put("bar", "baz");
        expected.put("foo", Collections.singletonMap("baz", 6));

        assertEquals(expected, filtered);

        // exclude on wildcard
        include = new CharacterRunAutomaton(
            Operations.minus(Automata.makeAnyString(), Automatons.patterns("foo.*"), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)
        );
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = Collections.singletonMap("bar", "baz");

        assertEquals(expected, filtered);

        // include on inner array
        map = new HashMap<>();
        List<Object> subArray = new ArrayList<>();
        subMap = new HashMap<>();
        subMap.put("bar", 42);
        subMap.put("baz", "foo");
        subArray.add(subMap);
        subArray.add(12);
        map.put("foo", subArray);

        include = new CharacterRunAutomaton(Automatons.patterns("foo.bar"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        subArray = new ArrayList<>();
        subMap = new HashMap<>();
        subMap.put("bar", 42);
        subArray.add(subMap);
        expected.put("foo", subArray);

        assertEquals(expected, filtered);

        // include on inner array 2
        include = new CharacterRunAutomaton(Automatons.patterns("foo"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        subArray = new ArrayList<>();
        subArray.add(12);
        expected.put("foo", subArray);

        assertEquals(expected, filtered);

        // exclude on inner array
        include = new CharacterRunAutomaton(
            Operations.minus(Automata.makeAnyString(), Automatons.patterns("foo.baz"), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)
        );
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        subArray = new ArrayList<>();
        subMap = new HashMap<>();
        subMap.put("bar", 42);
        subArray.add(subMap);
        subArray.add(12);
        expected.put("foo", subArray);

        assertEquals(expected, filtered);

        // exclude on inner array 2
        include = new CharacterRunAutomaton(
            Operations.minus(Automata.makeAnyString(), Automatons.patterns("foo"), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT)
        );
        filtered = FieldSubsetReader.filter(map, include, 0);
        expected = new HashMap<>();
        subArray = new ArrayList<>();
        subMap = new HashMap<>();
        subMap.put("bar", 42);
        subMap.put("baz", "foo");
        subArray.add(subMap);
        expected.put("foo", subArray);

        assertEquals(expected, filtered);

        // json array objects that have no matching fields should be left empty instead of being removed:
        // (otherwise nested inner hit source filtering fails with AOOB)
        map = new HashMap<>();
        map.put("foo", "value");
        List<Map<?, ?>> values = new ArrayList<>();
        values.add(Collections.singletonMap("foo", "1"));
        values.add(Collections.singletonMap("baz", "2"));
        map.put("bar", values);

        include = new CharacterRunAutomaton(Automatons.patterns("bar.baz"));
        filtered = FieldSubsetReader.filter(map, include, 0);

        expected = new HashMap<>();
        expected.put("bar", Arrays.asList(new HashMap<>(), Collections.singletonMap("baz", "2")));
        assertEquals(expected, filtered);

        // a top-level empty array under a granted field must survive filtering: with nothing to deny, the empty array is kept.
        map = new HashMap<>();
        map.put("a", new ArrayList<>());
        include = new CharacterRunAutomaton(Automatons.patterns("a"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        assertEquals(Collections.singletonMap("a", Collections.emptyList()), filtered);

        // an empty array under a field that is only a prefix of a granted field (grant "a.b", value at "a") is likewise retained, even
        // though "a" is not itself an accept state.
        map = new HashMap<>();
        map.put("a", new ArrayList<>());
        include = new CharacterRunAutomaton(Automatons.patterns("a.b"));
        filtered = FieldSubsetReader.filter(map, include, 0);
        assertEquals(Collections.singletonMap("a", Collections.emptyList()), filtered);
    }

    public void testSourceFilteringWithSupplementaryCodePoints() {
        // Field names containing a supplementary (non-BMP) code point, e.g. U+1D54F, occupy two Java chars (a UTF-16
        // surrogate pair). Both the pattern automaton (Automatons#patterns) and the source-map matcher
        // (FieldSubsetReader#step) must walk whole code points; if the matcher steps by char it cannot traverse the
        // builder's single code-point transition, and a granted non-BMP field is wrongly stripped from _source.
        final String x = "\uD835\uDD4F"; // U+1D54F MATHEMATICAL DOUBLE-STRUCK CAPITAL X
        final String y = "\uD835\uDD50"; // U+1D550 (a different supplementary code point)

        // top-level: only "field𝕏" is granted; the other non-BMP field and the plain field are excluded
        Map<String, Object> map = new HashMap<>();
        map.put("field" + x, 1);
        map.put("field" + y, 2);
        map.put("plain", 3);

        CharacterRunAutomaton include = new CharacterRunAutomaton(Automatons.patterns("field" + x));
        Map<String, Object> filtered = FieldSubsetReader.filter(map, include, 0);
        assertEquals(Map.of("field" + x, 1), filtered);

        // nested object with non-BMP segments on both levels: "obj𝕏.inner𝕏" is granted, sibling is dropped
        Map<String, Object> inner = new HashMap<>();
        inner.put("inner" + x, 42);
        inner.put("other", 6);
        map = new HashMap<>();
        map.put("obj" + x, inner);

        include = new CharacterRunAutomaton(Automatons.patterns("obj" + x + ".inner" + x));
        filtered = FieldSubsetReader.filter(map, include, 0);
        assertEquals(Map.of("obj" + x, Map.of("inner" + x, 42)), filtered);
    }

    /**
     * test special handling for _field_names field.
     */
    public void testFieldNames() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldA", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldB", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        Set<String> fields = new HashSet<>();
        fields.add("fieldA");
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", FieldNamesFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        Terms terms = segmentReader.terms(FieldNamesFieldMapper.NAME);
        TermsEnum termsEnum = terms.iterator();
        assertEquals(new BytesRef("fieldA"), termsEnum.next());
        assertNull(termsEnum.next());

        // seekExact
        termsEnum = terms.iterator();
        assertTrue(termsEnum.seekExact(new BytesRef("fieldA")));
        assertFalse(termsEnum.seekExact(new BytesRef("fieldB")));

        // seekExact with TermState
        // first, collect TermState from underlying reader
        LeafReader unwrappedReader = FilterDirectoryReader.unwrap(ir).leaves().get(0).reader();
        Terms unwrappedTerms = unwrappedReader.terms(FieldNamesFieldMapper.NAME);
        TermsEnum unwrappedTE = unwrappedTerms.iterator();
        assertTrue(unwrappedTE.seekExact(new BytesRef("fieldB")));
        TermState termState = unwrappedTE.termState();

        // now try and seekExact with it
        TermsEnum badEnum = terms.iterator();
        expectThrows(IllegalStateException.class, () -> badEnum.seekExact(new BytesRef("fieldB"), termState));

        // seekCeil
        termsEnum = terms.iterator();
        assertEquals(SeekStatus.FOUND, termsEnum.seekCeil(new BytesRef("fieldA")));
        assertEquals(SeekStatus.NOT_FOUND, termsEnum.seekCeil(new BytesRef("field0000")));
        assertEquals(new BytesRef("fieldA"), termsEnum.term());
        assertEquals(SeekStatus.END, termsEnum.seekCeil(new BytesRef("fieldAAA")));
        assertEquals(SeekStatus.END, termsEnum.seekCeil(new BytesRef("fieldB")));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testFieldNamesTermStateForDeniedParentWithAllowedMultiField() throws Exception {
        DocumentMapper mapper = createMapperService(mapping(b -> {
            b.startObject("my_field");
            b.field("type", "text");
            b.field("norms", false);
            b.startObject("fields");
            b.startObject("keyword").field("type", "keyword").field("doc_values", false).endObject();
            b.endObject();
            b.endObject();
        })).documentMapper();

        try (
            Directory directory = newDirectory();
            StandardAnalyzer analyzer = new StandardAnalyzer();
            IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer))
        ) {
            ParsedDocument document = mapper.parse(source(b -> b.field("my_field", "test")));
            writer.addDocuments(document.docs());

            Automaton automaton = Automatons.patterns(List.of("my_field.keyword", FieldNamesFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                    fieldName -> false
                )
            ) {
                IndexSearcher searcher = new IndexSearcher(reader);
                TermQuery parentExistsQuery = new TermQuery(new Term(FieldNamesFieldMapper.NAME, "my_field"));

                assertEquals(1, searcher.count(new TermQuery(new Term("my_field.keyword", "test"))));
                assertEquals(1, searcher.count(new TermQuery(new Term(FieldNamesFieldMapper.NAME, "my_field.keyword"))));
                assertEquals(0, searcher.count(parentExistsQuery));
                assertEquals(0L, searcher.search(parentExistsQuery, 10).totalHits.value());

                TestUtil.checkReader(reader);
            }
        }
    }

    /**
     * test special handling for _field_names field (three fields, to exercise termsenum better)
     */
    public void testFieldNamesThreeFields() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        doc.add(new StringField("fieldC", "test", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldA", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldB", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldC", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", "fieldC", FieldNamesFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // see only two fields
        LeafReader segmentReader = ir.leaves().get(0).reader();
        Terms terms = segmentReader.terms(FieldNamesFieldMapper.NAME);
        TermsEnum termsEnum = terms.iterator();
        assertEquals(new BytesRef("fieldA"), termsEnum.next());
        assertEquals(new BytesRef("fieldC"), termsEnum.next());
        assertNull(termsEnum.next());

        // seekExact
        termsEnum = terms.iterator();
        assertTrue(termsEnum.seekExact(new BytesRef("fieldA")));
        assertFalse(termsEnum.seekExact(new BytesRef("fieldB")));
        assertTrue(termsEnum.seekExact(new BytesRef("fieldC")));

        // seekCeil
        termsEnum = terms.iterator();
        assertEquals(SeekStatus.FOUND, termsEnum.seekCeil(new BytesRef("fieldA")));
        assertEquals(SeekStatus.NOT_FOUND, termsEnum.seekCeil(new BytesRef("fieldB")));
        assertEquals(new BytesRef("fieldC"), termsEnum.term());
        assertEquals(SeekStatus.END, termsEnum.seekCeil(new BytesRef("fieldD")));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test _field_names where a field is permitted, but doesn't exist in the segment.
     */
    public void testFieldNamesMissing() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldA", Field.Store.NO));
        doc.add(new StringField(FieldNamesFieldMapper.NAME, "fieldB", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", "fieldC", FieldNamesFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        Terms terms = segmentReader.terms(FieldNamesFieldMapper.NAME);

        // seekExact
        TermsEnum termsEnum = terms.iterator();
        assertFalse(termsEnum.seekExact(new BytesRef("fieldC")));

        // seekCeil
        termsEnum = terms.iterator();
        assertEquals(SeekStatus.END, termsEnum.seekCeil(new BytesRef("fieldC")));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test where _field_names does not exist
     */
    public void testFieldNamesOldIndex() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        iw.addDocument(doc);

        // open reader
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", SourceFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // see only one field
        LeafReader segmentReader = ir.leaves().get(0).reader();
        assertNull(segmentReader.terms(FieldNamesFieldMapper.NAME));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /** test that core cache key (needed for NRT) is working */
    public void testCoreCacheKey() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        iwc.setMaxBufferedDocs(100);
        iwc.setMergePolicy(NoMergePolicy.INSTANCE);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add two docs, id:0 and id:1
        Document doc = new Document();
        Field idField = new StringField("id", "", Field.Store.NO);
        doc.add(idField);
        idField.setStringValue("0");
        iw.addDocument(doc);
        idField.setStringValue("1");
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("id")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );
        assertEquals(2, ir.numDocs());
        assertEquals(1, ir.leaves().size());

        // delete id:0 and reopen
        iw.deleteDocuments(new Term("id", "0"));
        DirectoryReader ir2 = DirectoryReader.openIfChanged(ir);

        // we should have the same cache key as before
        assertEquals(1, ir2.numDocs());
        assertEquals(1, ir2.leaves().size());
        assertSame(ir.leaves().get(0).reader().getCoreCacheHelper().getKey(), ir2.leaves().get(0).reader().getCoreCacheHelper().getKey());

        TestUtil.checkReader(ir);
        IOUtils.close(ir, ir2, iw, dir);
    }

    /**
     * test filtering the only vector fields
     */
    public void testFilterAwayAllVectors() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        FieldType ft = new FieldType(StringField.TYPE_NOT_STORED);
        ft.setStoreTermVectors(true);
        doc.add(new Field("fieldA", "testA", ft));
        doc.add(new StringField("fieldB", "testB", Field.Store.NO)); // no vectors
        iw.addDocument(doc);

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldB")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // sees no fields
        assertNull(ir.termVectors().get(0));

        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    /**
     * test filtering an index with no fields
     */
    public void testEmpty() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);
        iw.addDocument(new Document());

        // open reader
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        // see no fields
        LeafReader segmentReader = ir.leaves().get(0).reader();
        Set<String> seenFields = new HashSet<>();
        for (FieldInfo info : segmentReader.getFieldInfos()) {
            seenFields.add(info.name);
        }
        assertEquals(0, seenFields.size());
        assertNull(segmentReader.terms("foo"));

        // see no vectors
        assertNull(segmentReader.termVectors().get(0));

        // see no stored fields
        {
            Document document = segmentReader.storedFields().document(0);
            assertEquals(0, document.getFields().size());
        }
        TestUtil.checkReader(ir);
        IOUtils.close(ir, iw, dir);
    }

    public void testWrapTwice() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);
        iw.close();

        final DirectoryReader directoryReader = FieldSubsetReader.wrap(
            DirectoryReader.open(dir),
            new CharacterRunAutomaton(Automata.makeString("fieldA")),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> FieldSubsetReader.wrap(
                directoryReader,
                new CharacterRunAutomaton(Automata.makeString("fieldA")),
                IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                (fieldName) -> false
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "Can't wrap [class org.elasticsearch.xpack.core.security.authz.accesscontrol"
                    + ".FieldSubsetReader$FieldSubsetDirectoryReader] twice"
            )
        );
        directoryReader.close();
        dir.close();
    }

    @SuppressWarnings("unchecked")
    public void testMappingsFilteringDuelWithSourceFiltering() throws Exception {
        ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(
                IndexMetadata.builder("index").settings(indexSettings(IndexVersion.current(), 1, 0)).putMapping(MAPPING_TEST_ITEM).build(),
                true
            )
            .build();

        {
            FieldPermissionsDefinition definition = new FieldPermissionsDefinition(new String[] { "*inner1" }, Strings.EMPTY_ARRAY);
            FieldPermissions fieldPermissions = new FieldPermissions(definition);
            Map<String, MappingMetadata> mappings = projectMetadata.findMappings(
                new String[] { "index" },
                index -> fieldPermissions::grantsAccessTo,
                Metadata.ON_NEXT_INDEX_FIND_MAPPINGS_NOOP
            );
            MappingMetadata index = mappings.get("index");
            Map<String, Object> sourceAsMap = index.getSourceAsMap();
            assertEquals(1, sourceAsMap.size());
            Map<String, Object> properties = (Map<String, Object>) sourceAsMap.get("properties");
            assertEquals(2, properties.size());
            Map<String, Object> objectMapping = (Map<String, Object>) properties.get("object");
            assertEquals(1, objectMapping.size());
            Map<String, Object> objectProperties = (Map<String, Object>) objectMapping.get("properties");
            assertEquals(1, objectProperties.size());
            assertTrue(objectProperties.containsKey("inner1"));
            Map<String, Object> nestedMapping = (Map<String, Object>) properties.get("nested");
            assertEquals(2, nestedMapping.size());
            assertEquals("nested", nestedMapping.get("type"));
            Map<String, Object> nestedProperties = (Map<String, Object>) nestedMapping.get("properties");
            assertEquals(1, nestedProperties.size());
            assertTrue(nestedProperties.containsKey("inner1"));

            Automaton automaton = FieldPermissions.initializePermittedFieldsAutomaton(definition);
            CharacterRunAutomaton include = new CharacterRunAutomaton(automaton);
            Map<String, Object> stringObjectMap = XContentHelper.convertToMap(XContentType.JSON.xContent(), DOC_TEST_ITEM, false);
            Map<String, Object> filtered = FieldSubsetReader.filter(stringObjectMap, include, 0);
            assertEquals(2, filtered.size());
            Map<String, Object> object = (Map<String, Object>) filtered.get("object");
            assertEquals(1, object.size());
            assertTrue(object.containsKey("inner1"));
            List<Map<String, Object>> nested = (List<Map<String, Object>>) filtered.get("nested");
            assertEquals(2, nested.size());
            for (Map<String, Object> objectMap : nested) {
                assertEquals(1, objectMap.size());
                assertTrue(objectMap.containsKey("inner1"));
            }
        }
        {
            FieldPermissionsDefinition definition = new FieldPermissionsDefinition(new String[] { "object*" }, Strings.EMPTY_ARRAY);
            FieldPermissions fieldPermissions = new FieldPermissions(definition);
            Map<String, MappingMetadata> mappings = projectMetadata.findMappings(
                new String[] { "index" },
                index -> fieldPermissions::grantsAccessTo,
                Metadata.ON_NEXT_INDEX_FIND_MAPPINGS_NOOP
            );
            MappingMetadata index = mappings.get("index");
            Map<String, Object> sourceAsMap = index.getSourceAsMap();
            assertEquals(1, sourceAsMap.size());
            Map<String, Object> properties = (Map<String, Object>) sourceAsMap.get("properties");
            assertEquals(1, properties.size());
            Map<String, Object> objectMapping = (Map<String, Object>) properties.get("object");
            assertEquals(1, objectMapping.size());
            Map<String, Object> objectProperties = (Map<String, Object>) objectMapping.get("properties");
            assertEquals(2, objectProperties.size());
            Map<String, Object> inner1 = (Map<String, Object>) objectProperties.get("inner1");
            assertEquals(2, inner1.size());
            assertEquals("text", inner1.get("type"));
            Map<String, Object> inner1Fields = (Map<String, Object>) inner1.get("fields");
            assertEquals(1, inner1Fields.size());
            Map<String, Object> inner1Keyword = (Map<String, Object>) inner1Fields.get("keyword");
            assertEquals(1, inner1Keyword.size());
            assertEquals("keyword", inner1Keyword.get("type"));
            Map<String, Object> inner2 = (Map<String, Object>) objectProperties.get("inner2");
            assertEquals(1, inner2.size());
            assertEquals("keyword", inner2.get("type"));

            Automaton automaton = FieldPermissions.initializePermittedFieldsAutomaton(definition);
            CharacterRunAutomaton include = new CharacterRunAutomaton(automaton);
            Map<String, Object> stringObjectMap = XContentHelper.convertToMap(XContentType.JSON.xContent(), DOC_TEST_ITEM, false);
            Map<String, Object> filtered = FieldSubsetReader.filter(stringObjectMap, include, 0);
            assertEquals(1, filtered.size());
            Map<String, Object> object = (Map<String, Object>) filtered.get("object");
            assertEquals(2, object.size());
            assertTrue(object.containsKey("inner1"));
            assertTrue(object.containsKey("inner2"));
        }
        {
            FieldPermissionsDefinition definition = new FieldPermissionsDefinition(new String[] { "object" }, Strings.EMPTY_ARRAY);
            FieldPermissions fieldPermissions = new FieldPermissions(definition);
            Map<String, MappingMetadata> mappings = projectMetadata.findMappings(
                new String[] { "index" },
                index -> fieldPermissions::grantsAccessTo,
                Metadata.ON_NEXT_INDEX_FIND_MAPPINGS_NOOP
            );
            MappingMetadata index = mappings.get("index");
            Map<String, Object> sourceAsMap = index.getSourceAsMap();
            assertEquals(1, sourceAsMap.size());
            Map<String, Object> properties = (Map<String, Object>) sourceAsMap.get("properties");
            assertEquals(1, properties.size());
            Map<String, Object> objectMapping = (Map<String, Object>) properties.get("object");
            assertEquals(1, objectMapping.size());
            Map<String, Object> objectProperties = (Map<String, Object>) objectMapping.get("properties");
            assertEquals(0, objectProperties.size());

            Automaton automaton = FieldPermissions.initializePermittedFieldsAutomaton(definition);
            CharacterRunAutomaton include = new CharacterRunAutomaton(automaton);
            Map<String, Object> stringObjectMap = XContentHelper.convertToMap(XContentType.JSON.xContent(), DOC_TEST_ITEM, false);
            Map<String, Object> filtered = FieldSubsetReader.filter(stringObjectMap, include, 0);
            // TODO FLS filters out empty objects from source, although they are granted access.
            // When filtering mappings though we keep them.
            assertEquals(0, filtered.size());
            /*assertEquals(1, filtered.size());
            Map<String, Object> object = (Map<String, Object>)filtered.get("object");
            assertEquals(0, object.size());*/
        }
        {
            FieldPermissionsDefinition definition = new FieldPermissionsDefinition(new String[] { "nested.inner2" }, Strings.EMPTY_ARRAY);
            FieldPermissions fieldPermissions = new FieldPermissions(definition);
            Map<String, MappingMetadata> mappings = projectMetadata.findMappings(
                new String[] { "index" },
                index -> fieldPermissions::grantsAccessTo,
                Metadata.ON_NEXT_INDEX_FIND_MAPPINGS_NOOP
            );
            MappingMetadata index = mappings.get("index");
            Map<String, Object> sourceAsMap = index.getSourceAsMap();
            assertEquals(1, sourceAsMap.size());
            Map<String, Object> properties = (Map<String, Object>) sourceAsMap.get("properties");
            assertEquals(1, properties.size());
            Map<String, Object> nestedMapping = (Map<String, Object>) properties.get("nested");
            assertEquals(2, nestedMapping.size());
            assertEquals("nested", nestedMapping.get("type"));
            Map<String, Object> nestedProperties = (Map<String, Object>) nestedMapping.get("properties");
            assertEquals(1, nestedProperties.size());
            assertTrue(nestedProperties.containsKey("inner2"));

            Automaton automaton = FieldPermissions.initializePermittedFieldsAutomaton(definition);
            CharacterRunAutomaton include = new CharacterRunAutomaton(automaton);
            Map<String, Object> stringObjectMap = XContentHelper.convertToMap(XContentType.JSON.xContent(), DOC_TEST_ITEM, false);
            Map<String, Object> filtered = FieldSubsetReader.filter(stringObjectMap, include, 0);
            assertEquals(1, filtered.size());
            List<Map<String, Object>> nested = (List<Map<String, Object>>) filtered.get("nested");
            assertEquals(2, nested.size());
            for (Map<String, Object> objectMap : nested) {
                assertEquals(1, objectMap.size());
                assertTrue(objectMap.containsKey("inner2"));
            }
        }
    }

    public void testProducesStoredFieldsReader() throws Exception {
        Directory dir = newDirectory();
        IndexWriterConfig iwc = new IndexWriterConfig(null);
        IndexWriter iw = new IndexWriter(dir, iwc);

        // add document with 2 fields
        Document doc = new Document();
        doc.add(new StringField("fieldA", "test", Field.Store.NO));
        doc.add(new StringField("fieldB", "test", Field.Store.NO));
        iw.addDocument(doc);
        iw.commit();

        // add document with 2 fields
        doc = new Document();
        doc.add(new StringField("fieldA", "test2", Field.Store.NO));
        doc.add(new StringField("fieldB", "test2", Field.Store.NO));
        iw.addDocument(doc);
        iw.commit();

        // open reader
        Automaton automaton = Automatons.patterns(Arrays.asList("fieldA", SourceFieldMapper.NAME));
        DirectoryReader ir = FieldSubsetReader.wrap(
            DirectoryReader.open(iw),
            new CharacterRunAutomaton(automaton),
            IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
            (fieldName) -> false
        );

        TestUtil.checkReader(ir);
        assertThat(ir.leaves().size(), greaterThanOrEqualTo(1));
        for (LeafReaderContext context : ir.leaves()) {
            assertThat(context.reader(), instanceOf(SequentialStoredFieldsLeafReader.class));
            SequentialStoredFieldsLeafReader lf = (SequentialStoredFieldsLeafReader) context.reader();
            assertNotNull(lf.getSequentialStoredFieldsReader());
        }
        IOUtils.close(ir, iw, dir);
    }

    public void testSyntheticSourceWithCopyToAndFLSCoalesced() throws Exception {
        final DocumentMapper mapper = createMapperService(
            Settings.builder().put("index.mapping.source.mode", "synthetic").build(),
            mapping(b -> {
                b.startObject("user").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("domain").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("catch_all").field("type", "text").endObject();
            })
        ).documentMapper();

        try (Directory directory = newDirectory()) {
            final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig());
            final ParsedDocument doc = mapper.parse(source(b -> {
                b.field("user", "darth.vader");
                b.field("domain", "empire.gov");
            }));
            writer.addDocuments(doc.docs());
            writer.commit();

            final Automaton automaton = Automatons.patterns(Arrays.asList("user", "domain", IgnoredSourceFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.COALESCED_SINGLE_IGNORED_SOURCE,
                    (fieldName) -> false
                );
            ) {
                assertEquals(
                    "{\"domain\":\"empire.gov\",\"user\":\"darth.vader\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
            IOUtils.close(writer, directory);
        }
    }

    public void testSyntheticSourceWithCopyToAndFLSLegacy() throws Exception {
        final DocumentMapper mapper = createMapperService(
            IndexVersions.MATCH_ONLY_TEXT_STORED_AS_BYTES, // before IGNORED_SOURCE_COALESCED_ENTRIES_WITH_FF
            Settings.builder().put("index.mapping.source.mode", "synthetic").build(),
            mapping(b -> {
                b.startObject("user").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("domain").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("catch_all").field("type", "text").endObject();
            })
        ).documentMapper();

        try (Directory directory = newDirectory()) {
            final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig());
            final ParsedDocument doc = mapper.parse(source(b -> {
                b.field("user", "darth.vader");
                b.field("domain", "empire.gov");
            }));
            writer.addDocuments(doc.docs());
            writer.commit();

            final Automaton automaton = Automatons.patterns(Arrays.asList("user", "domain", IgnoredSourceFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.LEGACY_SINGLE_IGNORED_SOURCE,
                    (fieldName) -> false
                );
            ) {
                assertEquals(
                    "{\"domain\":\"empire.gov\",\"user\":\"darth.vader\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
            IOUtils.close(writer, directory);
        }
    }

    /**
     * Regression test for the case where the {@code copy_to} destination is a doc-values-backed field (e.g. keyword). The void
     * placeholder that synthetic source uses to suppress the destination's doc-values loader must survive FLS filtering, otherwise the
     * copied value leaks into {@code _source} even though no source-side stored field was accessed.
     * <p>
     * Covers {@link IgnoredSourceFieldMapper.IgnoredSourceFormat#DOC_VALUES_IGNORED_SOURCE} (the format used by logsdb and TSDB).
     */
    public void testSyntheticSourceWithCopyToKeywordDestinationAndFLSDocValues() throws Exception {
        Settings settings = Settings.builder()
            .put("index.mapping.source.mode", "synthetic")
            .put("index.use_time_series_doc_values_format", true)
            .build();

        // Match the version gating in IgnoredSourceFieldMapper#ignoredSourceFormat so the mapper actually writes the DOC_VALUES format the
        // reader below is wrapped with.
        IndexVersion docValuesFormatVersion = IndexVersions.IGNORED_SOURCE_AS_DOC_VALUES_NO_FF;

        final DocumentMapper mapper = createMapperService(docValuesFormatVersion, settings, mapping(b -> {
            b.startObject("user").field("type", "keyword").field("copy_to", "catch_all").endObject();
            b.startObject("domain").field("type", "keyword").field("copy_to", "catch_all").endObject();
            // keyword destination: has doc values; without the fix the copied values would leak via the doc-values loader
            b.startObject("catch_all").field("type", "keyword").endObject();
        })).documentMapper();

        try (Directory directory = newDirectory()) {
            final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig());
            final ParsedDocument doc = mapper.parse(source(b -> {
                b.field("user", "darth.vader");
                b.field("domain", "empire.gov");
            }));
            writer.addDocuments(doc.docs());
            writer.commit();

            // Grant user + domain (the sources) and _ignored_source, deny catch_all. The copied values must not appear under catch_all.
            final Automaton automaton = Automatons.patterns(Arrays.asList("user", "domain", IgnoredSourceFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE,
                    (fieldName) -> false
                )
            ) {
                assertEquals(
                    "{\"domain\":\"empire.gov\",\"user\":\"darth.vader\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
            IOUtils.close(writer, directory);
        }
    }

    /**
     * Regression test complementing {@link #testSyntheticSourceWithCopyToKeywordDestinationAndFLSDocValues()} for the coalesced format.
     * The coalesced path does not drop voids (it never enters {@code filterLegacyValue} for them), but adding explicit coverage locks in
     * the behaviour for a keyword destination that has doc values — the existing test only covers a {@code text} destination.
     */
    public void testSyntheticSourceWithCopyToKeywordDestinationAndFLSCoalesced() throws Exception {
        final DocumentMapper mapper = createMapperService(
            Settings.builder().put("index.mapping.source.mode", "synthetic").build(),
            mapping(b -> {
                b.startObject("user").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("domain").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("catch_all").field("type", "keyword").endObject();
            })
        ).documentMapper();

        try (Directory directory = newDirectory()) {
            final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig());
            final ParsedDocument doc = mapper.parse(source(b -> {
                b.field("user", "darth.vader");
                b.field("domain", "empire.gov");
            }));
            writer.addDocuments(doc.docs());
            writer.commit();

            final Automaton automaton = Automatons.patterns(Arrays.asList("user", "domain", IgnoredSourceFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.COALESCED_SINGLE_IGNORED_SOURCE,
                    (fieldName) -> false
                )
            ) {
                assertEquals(
                    "{\"domain\":\"empire.gov\",\"user\":\"darth.vader\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
            IOUtils.close(writer, directory);
        }
    }

    /**
     * Regression test complementing {@link #testSyntheticSourceWithCopyToKeywordDestinationAndFLSDocValues()} for the legacy format.
     */
    public void testSyntheticSourceWithCopyToKeywordDestinationAndFLSLegacy() throws Exception {
        final DocumentMapper mapper = createMapperService(
            IndexVersions.MATCH_ONLY_TEXT_STORED_AS_BYTES, // before IGNORED_SOURCE_COALESCED_ENTRIES_WITH_FF
            Settings.builder().put("index.mapping.source.mode", "synthetic").build(),
            mapping(b -> {
                b.startObject("user").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("domain").field("type", "keyword").field("copy_to", "catch_all").endObject();
                b.startObject("catch_all").field("type", "keyword").endObject();
            })
        ).documentMapper();

        try (Directory directory = newDirectory()) {
            final IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig());
            final ParsedDocument doc = mapper.parse(source(b -> {
                b.field("user", "darth.vader");
                b.field("domain", "empire.gov");
            }));
            writer.addDocuments(doc.docs());
            writer.commit();

            final Automaton automaton = Automatons.patterns(Arrays.asList("user", "domain", IgnoredSourceFieldMapper.NAME));
            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    DirectoryReader.open(writer),
                    new CharacterRunAutomaton(automaton),
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.LEGACY_SINGLE_IGNORED_SOURCE,
                    (fieldName) -> false
                )
            ) {
                assertEquals(
                    "{\"domain\":\"empire.gov\",\"user\":\"darth.vader\"}",
                    syntheticSource(mapper, reader, doc.docs().size() - 1)
                );
            }
            IOUtils.close(writer, directory);
        }
    }

    public void testMappedSourceGeometryMultiFieldRemainsAccessible() throws Exception {
        var mapperService = createMapperService(mapping(b -> {
            b.startObject("title");
            b.field("type", "text");
            b.startObject("fields");
            b.startObject("source_geometry").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("title", "visible")));
        doc.updateSeqID(0, 0);
        doc.version().setLongValue(0);

        var filter = new CharacterRunAutomaton(
            FieldPermissions.buildPermittedFieldsAutomaton(new String[] { "*" }, new String[] { "title" })
        );

        try (
            Directory directory = newDirectory();
            IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(new StandardAnalyzer()))
        ) {
            writer.addDocuments(doc.docs());

            try (
                DirectoryReader reader = FieldSubsetReader.wrap(
                    wrapInMockESDirectoryReader(DirectoryReader.open(writer)),
                    filter,
                    IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE,
                    name -> mapper.mappers().getFieldType(name) != null
                )
            ) {
                LeafReader leaf = reader.leaves().get(0).reader();

                assertNull(leaf.terms("title"));
                Terms terms = leaf.terms("title.source_geometry");
                assertNotNull(terms);
                assertTrue(terms.iterator().seekExact(new BytesRef("visible")));
            }
        }
    }

    /**
     * A flattened field keeps every key under a few Lucene field names: the keyless root, the keyed storage and its companions. Full
     * access (every key granted) leaves them as the role grants them; partial access (some but not every path at or below the field
     * granted) hides them all, since they cannot be filtered by key. Patterns keep their object-like meaning, so granting the field's
     * name alone grants no key. A mapped sub-field has its own Lucene field and is filtered by its own path either way. The stored
     * {@code _source} is filtered per key throughout, so hiding the storage keeps granted keys named like it ({@code counts}).
     */
    public void testFlattenedLuceneFieldsFollowKeyVisibility() throws Exception {
        String root = randomAlphaOfLength(5);
        String subField = root + ".response_time";
        List<String> storage = List.of(
            root,
            root + ".counts",
            root + "._keyed",
            root + "._keyed.counts",
            root + "._keyed._ignored",
            root + ".offsets",
            root + ".offsets.counts"
        );
        record Case(String[] grant, String[] except, boolean storageVisible, boolean subFieldVisible, Map<String, Object> source) {}
        Map<String, Object> storageNamedKeys = Map.of(
            "counts",
            randomAlphaOfLength(5),
            "offsets",
            randomAlphaOfLength(5),
            "_keyed",
            randomAlphaOfLength(5)
        );
        Map<String, Object> fullLabels = new HashMap<>(storageNamedKeys);
        fullLabels.putAll(Map.of("env", "prod", "secret", "hunter2"));
        Map<String, Object> exceptSecretLabels = new HashMap<>(storageNamedKeys);
        exceptSecretLabels.put("env", "prod");
        Map<String, Object> fullSource = Map.of("name", "A", root, fullLabels);
        Map<String, Object> exceptSecretSource = Map.of("name", "A", root, exceptSecretLabels);
        Map<String, Object> envSource = Map.of("name", "A", root, Map.of("env", "prod"));
        Map<String, Object> noLabelsSource = Map.of("name", "A");
        List<Case> cases = List.of(
            new Case(new String[] { "name", root, root + ".*" }, null, true, true, fullSource),
            new Case(new String[] { "*" }, new String[] { root + ".secret" }, false, true, exceptSecretSource),
            new Case(new String[] { "name", root + ".env" }, null, false, false, envSource),
            new Case(new String[] { "name", root }, null, false, false, noLabelsSource)
        );

        try (Directory dir = newDirectory(); IndexWriter iw = new IndexWriter(dir, new IndexWriterConfig(null))) {
            Document doc = new Document();
            doc.add(new StringField(root, "prod", Field.Store.NO));
            doc.add(new NumericDocValuesField(root + ".counts", 1));
            doc.add(new StringField(root + "._keyed", "env\0prod", Field.Store.NO));
            doc.add(new SortedSetDocValuesField(root + "._keyed", new BytesRef("env\0prod")));
            doc.add(new NumericDocValuesField(root + "._keyed.counts", 1));
            doc.add(new BinaryDocValuesField(root + "._keyed._ignored", new BytesRef("v")));
            doc.add(new BinaryDocValuesField(root + ".offsets", new BytesRef("secret\0v")));
            doc.add(new NumericDocValuesField(root + ".offsets.counts", 1));
            doc.add(new NumericDocValuesField(subField, 1));
            doc.add(new StringField("name", "A", Field.Store.NO));
            doc.add(new StoredField(SourceFieldMapper.NAME, new BytesRef(Strings.toString(JsonXContent.contentBuilder().map(fullSource)))));
            iw.addDocument(doc);

            IndexSettings indexSettings = createIndexSettings(IndexVersion.current(), Settings.EMPTY);
            for (Case c : cases) {
                FieldPermissions permissions = new FieldPermissions(new FieldPermissionsDefinition(c.grant(), c.except()));
                try (
                    DirectoryReader ir = permissions.filter(
                        wrapInMockESDirectoryReader(DirectoryReader.open(iw)),
                        indexSettings,
                        (fieldName) -> true,
                        Set.of(root)
                    )
                ) {
                    LeafReader leaf = ir.leaves().get(0).reader();
                    FieldInfos fieldInfos = leaf.getFieldInfos();
                    for (String name : storage) {
                        assertThat(c + " " + name, fieldInfos.fieldInfo(name) != null, equalTo(c.storageVisible()));
                    }
                    assertThat(c.toString(), fieldInfos.fieldInfo(subField) != null, equalTo(c.subFieldVisible()));
                    assertNotNull(fieldInfos.fieldInfo("name"));
                    BytesRef source = leaf.storedFields().document(0).getBinaryValue(SourceFieldMapper.NAME);
                    assertThat(c.toString(), XContentHelper.convertToMap(new BytesArray(source), true).v2(), equalTo(c.source()));
                }
            }
        }
    }

    /** Under partial access the keyed storage is hidden, but a value kept in {@code _ignored_source} is still filtered per key. */
    public void testFlattenedPartialAccessFiltersIgnoredSourcePerKey() throws Exception {
        Settings mapperSettings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        IndexSettings indexSettings = createIndexSettings(IndexVersion.current(), mapperSettings);
        DocumentMapper mapper = createMapperService(IndexVersion.current(), mapperSettings, mapping(b -> {
            b.startObject("name").field("type", "keyword").endObject();
            b.startObject("labels").field("type", "flattened").field("synthetic_source_keep", "all").endObject();
        })).documentMapper();
        Set<String> flattenedFields = mapper.mappers().flattenedFields();
        assertThat(flattenedFields, equalTo(Set.of("labels")));

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(source(b -> {
                b.field("name", "A");
                b.startObject("labels").field("env", "prod").field("secret", "hunter2").endObject();
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            record Case(String[] grant, String[] except, boolean keyedVisible, Map<String, Object> source) {}
            List<Case> cases = List.of(
                new Case(
                    new String[] { "*" },
                    new String[] { "labels.secret" },
                    false,
                    Map.of("name", "A", "labels", Map.of("env", "prod"))
                ),
                new Case(
                    new String[] { "name", "labels", "labels.*" },
                    null,
                    true,
                    Map.of("name", "A", "labels", Map.of("env", "prod", "secret", "hunter2"))
                )
            );
            for (Case c : cases) {
                FieldPermissions permissions = new FieldPermissions(new FieldPermissionsDefinition(c.grant(), c.except()));
                try (
                    DirectoryReader reader = permissions.filter(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        indexSettings,
                        (fieldName) -> mapper.mappers().getFieldType(fieldName) != null,
                        flattenedFields
                    )
                ) {
                    LeafReader leaf = reader.leaves().get(0).reader();
                    assertThat(c.toString(), leaf.getSortedSetDocValues("labels._keyed") != null, equalTo(c.keyedVisible()));
                    String syntheticSource = syntheticSource(mapper, reader, doc.docs().size() - 1);
                    assertThat(c.toString(), XContentHelper.convertToMap(new BytesArray(syntheticSource), true).v2(), equalTo(c.source()));
                }
            }
        }
    }

    /**
     * Partial access must hide every Lucene field a flattened field writes, in every storage layout, since none can be filtered by key: the
     * root and keyed values with their {@code .counts} companions under binary doc values, the values over {@code ignore_above}, and the
     * {@code labels.offsets} field that records each array key's name and length when arrays are kept for synthetic source (left visible,
     * it makes synthetic source rebuild every array key, hidden ones included, as an array of nulls). The fields come from a document
     * parsed by the real mapper, so a companion added later is covered too. The real mapping lookup is used because it reports companions
     * such as {@code labels.offsets} as mapped keys, which keeps the reader from tying them to their parent's visibility.
     */
    public void testFlattenedPartialAccessHidesEveryStorageField() throws Exception {
        for (boolean binaryDocValues : new boolean[] { false, true }) {
            Settings mapperSettings = Settings.builder()
                .put("index.mapping.source.mode", "synthetic")
                .put("index.mapping.synthetic_source_keep", "arrays")
                .put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), binaryDocValues)
                .build();
            IndexSettings indexSettings = createIndexSettings(IndexVersion.current(), mapperSettings);
            DocumentMapper mapper = createMapperService(IndexVersion.current(), mapperSettings, mapping(b -> {
                b.startObject("name").field("type", "keyword").endObject();
                b.startObject("labels").field("type", "flattened").field("ignore_above", 10).endObject();
            })).documentMapper();
            String name = randomAlphaOfLength(5);
            Map<String, Object> labels = Map.of(
                "env",
                randomList(2, 4, () -> randomAlphaOfLength(5)),
                "secret",
                randomList(2, 4, () -> randomAlphaOfLength(5)),
                "note",
                randomAlphaOfLength(20)
            );

            try (Directory directory = newDirectory()) {
                RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
                ParsedDocument doc = mapper.parse(source(b -> b.field("name", name).field("labels", labels)));
                doc.updateSeqID(0, 0);
                doc.version().setLongValue(0);
                iw.addDocuments(doc.docs());
                iw.close();
                Set<String> storage = doc.rootDoc()
                    .getFields()
                    .stream()
                    .map(IndexableField::name)
                    .filter(field -> field.equals("labels") || field.startsWith("labels."))
                    .collect(Collectors.toSet());
                assertThat(storage, hasItems("labels._keyed", "labels.offsets", "labels._keyed._ignored"));
                if (binaryDocValues) {
                    assertThat(storage, hasItems("labels.counts", "labels._keyed.counts"));
                }

                record Case(String[] grant, String[] except, boolean storageVisible, Map<String, Object> source) {}
                List<Case> cases = List.of(
                    new Case(new String[] { "*" }, new String[] { "labels.secret" }, false, Map.of("name", name)),
                    new Case(new String[] { "name", "labels", "labels.*" }, null, true, Map.of("name", name, "labels", labels))
                );
                for (Case c : cases) {
                    FieldPermissions permissions = new FieldPermissions(new FieldPermissionsDefinition(c.grant(), c.except()));
                    try (
                        DirectoryReader reader = permissions.filter(
                            wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                            indexSettings,
                            (fieldName) -> mapper.mappers().getFieldType(fieldName) != null,
                            mapper.mappers().flattenedFields()
                        )
                    ) {
                        FieldInfos fieldInfos = reader.leaves().get(0).reader().getFieldInfos();
                        for (String field : storage) {
                            assertThat(c + " " + field, fieldInfos.fieldInfo(field) != null, equalTo(c.storageVisible()));
                        }
                        String syntheticSource = syntheticSource(mapper, reader, doc.docs().size() - 1);
                        assertThat(
                            c.toString(),
                            XContentHelper.convertToMap(new BytesArray(syntheticSource), true).v2(),
                            equalTo(c.source())
                        );
                    }
                }
            }
        }
    }

    /**
     * A mapped sub-field named like a storage field ({@code labels.counts}) has the same Lucene name, so partial access hides it with the
     * storage, failing closed, while full access leaves it visible.
     */
    public void testFlattenedPartialAccessHidesSubFieldNamedLikeStorage() throws Exception {
        Settings mapperSettings = Settings.builder().put("index.mapping.source.mode", "synthetic").build();
        IndexSettings indexSettings = createIndexSettings(IndexVersion.current(), mapperSettings);
        DocumentMapper mapper = createMapperService(IndexVersion.current(), mapperSettings, mapping(b -> {
            b.startObject("labels").field("type", "flattened");
            b.startObject("properties").startObject("counts").field("type", "long").endObject().endObject();
            b.endObject();
        })).documentMapper();

        try (Directory directory = newDirectory()) {
            RandomIndexWriter iw = indexWriterForSyntheticSource(directory);
            ParsedDocument doc = mapper.parse(
                source(
                    b -> b.startObject("labels")
                        .field("counts", randomNonNegativeLong())
                        .field("secret", randomAlphaOfLength(5))
                        .endObject()
                )
            );
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
            iw.close();

            for (boolean partial : new boolean[] { true, false }) {
                FieldPermissions permissions = new FieldPermissions(
                    partial
                        ? new FieldPermissionsDefinition(new String[] { "*" }, new String[] { "labels.secret" })
                        : new FieldPermissionsDefinition(new String[] { "labels", "labels.*" }, null)
                );
                try (
                    DirectoryReader reader = permissions.filter(
                        wrapInMockESDirectoryReader(DirectoryReader.open(directory)),
                        indexSettings,
                        (fieldName) -> mapper.mappers().getFieldType(fieldName) != null,
                        mapper.mappers().flattenedFields()
                    )
                ) {
                    FieldInfos fieldInfos = reader.leaves().get(0).reader().getFieldInfos();
                    assertThat("partial=" + partial, fieldInfos.fieldInfo("labels.counts") != null, equalTo(partial == false));
                }
            }
        }
    }

    private static final String DOC_TEST_ITEM = """
        {
          "field_text" : "text",
          "object" : {
            "inner1" : "text",
            "inner2" : "keyword"
          },
          "nested" : [
            {
              "inner1" : 1,
              "inner2" : "2017/12/12"
            },
            {
              "inner1" : 2,
              "inner2" : "2017/11/11"
            }
          ]
        }""";

    private static final String MAPPING_TEST_ITEM = """
        {
          "_doc": {
            "properties" : {
              "field_text" : {
                "type":"text"
              },
              "object" : {
                "properties" : {
                  "inner1" : {
                    "type": "text",
                    "fields" : {
                      "keyword" : {
                        "type" : "keyword"
                      }
                    }
                  },
                  "inner2" : {
                    "type": "keyword"
                  }
                }
              },
              "nested" : {
                "type":"nested",
                "properties" : {
                  "inner1" : {
                    "type": "integer"
                  },
                  "inner2" : {
                    "type": "date"
                  }
                }
              }
            }
          }
        }""";
}
