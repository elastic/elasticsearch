/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.LiveDocsFormat;
import org.apache.lucene.codecs.NormsFormat;
import org.apache.lucene.codecs.PointsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.StoredFieldsFormat;
import org.apache.lucene.codecs.TermVectorsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingDocValuesFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingLiveDocsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingNormsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingPointsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingPostingsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingStoredFieldsFormat;
import org.apache.lucene.tests.codecs.asserting.AssertingTermVectorsFormat;
import org.elasticsearch.index.codec.ElasticsearchCodec;

class AssertingFormatWrapper extends ElasticsearchCodec.FormatWrapper {
    public PostingsFormat wrap(PostingsFormat format) {
        return new AssertingPostingsFormat(format);
    }

    /* Requires merge to be wrapped - https://github.com/apache/lucene/pull/17099
    public DocValuesFormat wrap(DocValuesFormat format) {
        return new AssertingDocValuesFormat(format);
    }*/

    /* There are lucene bugs in this wrapper - https://github.com/apache/lucene/pull/17099
    public KnnVectorsFormat wrap(KnnVectorsFormat format) {
        return new AssertingKnnVectorsFormat(format);
    }*/

    public StoredFieldsFormat wrap(StoredFieldsFormat format) {
        return new AssertingStoredFieldsFormat(format);
    }

    public PointsFormat wrap(PointsFormat format) {
        return new AssertingPointsFormat(format);
    }

    public NormsFormat wrap(NormsFormat format) {
        return new AssertingNormsFormat(format);
    }

    public TermVectorsFormat wrap(TermVectorsFormat format) {
        return new AssertingTermVectorsFormat(format);
    }

    public LiveDocsFormat wrap(LiveDocsFormat format) {
        return new AssertingLiveDocsFormat(format);
    }
}
