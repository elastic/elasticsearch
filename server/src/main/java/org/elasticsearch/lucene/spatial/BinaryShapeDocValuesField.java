/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.lucene.spatial;

import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.index.mapper.CustomDocValuesField;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class BinaryShapeDocValuesField extends CustomDocValuesField {

    private final List<IndexableField> fields;
    private final CoordinateEncoder coordinateEncoder;
    private final CentroidCalculator centroidCalculator;
    private final boolean supportsReconstruction;
    private final List<Geometry> geometries;

    /**
     * @param format the format to write. Field mappers write the format of their index version
     *               ({@link GeometryDocValueFormat#forIndexVersion}). {@link GeometryDocValueFormat#LEGACY} is
     *               also cheaper for transient encodings that only need the triangle tree.
     */
    public BinaryShapeDocValuesField(String name, CoordinateEncoder coordinateEncoder, GeometryDocValueFormat format) {
        super(name);
        this.fields = new ArrayList<>();
        this.coordinateEncoder = coordinateEncoder;
        this.centroidCalculator = new CentroidCalculator();
        this.supportsReconstruction = format == GeometryDocValueFormat.V2;
        this.geometries = new ArrayList<>();
    }

    /**
     * Add tessellated fields and a geometry that needs no normalization, which is used for both centroid
     * calculation and connectivity reconstruction.
     *
     * @param fields   tessellated triangle fields from the indexer
     * @param geometry the geometry, the same before and after normalization
     */
    public void add(List<IndexableField> fields, Geometry geometry) {
        add(fields, geometry, geometry);
    }

    /**
     * Add tessellated fields, the original geometry and its normalized form. The centroid is calculated
     * from the original geometry, since the parts of a geometry split at the dateline do not share its
     * centroid. The normalized geometry is stored for reconstruction, so reconstructed geometries are those
     * that were indexed and that fetching from source returns, differing only in coordinate quantization.
     *
     * @param fields             tessellated triangle fields from the indexer
     * @param geometry           the original geometry
     * @param normalizedGeometry the geometry as normalized by the indexer
     */
    public void add(List<IndexableField> fields, Geometry geometry, Geometry normalizedGeometry) {
        this.fields.addAll(fields);
        this.centroidCalculator.add(geometry);
        if (supportsReconstruction) {
            this.geometries.add(normalizedGeometry);
        }
    }

    /**
     * True once a geometry with tessellated fields was added. Without any, there is no triangle tree to encode, so the
     * field must not be written.
     */
    public boolean hasFields() {
        return fields.isEmpty() == false;
    }

    @Override
    public BytesRef binaryValue() {
        try {
            return supportsReconstruction
                ? GeometryDocValueWriter.write(fields, coordinateEncoder, centroidCalculator, geometries)
                : GeometryDocValueWriter.writeLegacy(fields, coordinateEncoder, centroidCalculator);
        } catch (IOException e) {
            throw new ElasticsearchException("failed to encode shape", e);
        }
    }
}
