/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.ingest;

import org.elasticsearch.action.index.IndexRequest;

import java.util.Map;

/**
 * Takes the source of a document once the last of its ingest pipelines has finished, which lets the caller of
 * {@link IngestService} choose the form that the source takes from there on. By default it is put back on the index request.
 * A pipeline leaves a document as a map, and a caller that is going to encode the document into another form anyway can do so
 * from the map, rather than have it serialized only to parse it again.
 *
 * <p>Calls may come concurrently from any thread that completes a document's pipelines, one call per document that was kept.
 */
@FunctionalInterface
public interface IngestedSourceWriter {

    /** Serializes the source in the content type that the request had, which is what indexing a document needs by default. */
    IngestedSourceWriter SERIALIZE = (request, source) -> {
        request.source(source, request.getContentType(), false);
        return request.indexSource().byteLength();
    };

    /**
     * Writes the source of the document of {@code request}, whose metadata, such as the index that it targets, is already what the
     * pipelines made it. The source is written to the request, or kept by the writer for the request in a form of its own.
     *
     * <p>The size that is returned is what the document is taken to occupy from here on: its growth over the size of the source
     * that the request came with is charged to the {@link IngestMemoryAccountant}. The writer returns it, rather than have it read
     * from the request, because the request may not hold the source in a form that has a length, or may not hold it yet. A
     * writer that keeps the source in a form of its own returns the bytes that it holds for the document. A size that is not
     * larger than that of the original source charges nothing, and gives nothing back.
     *
     * <p>If the writer throws, or if that charge is rejected, the document fails and the request is given its original source
     * again. That is all that is undone: the writer is not called again, so anything else that it changed is its own responsibility
     * to undo.
     *
     * <p>Only the source of the request is for the writer to change. Its metadata is left as the pipelines made it.
     *
     * @param request the request of the document, which still holds the source that it had before its pipelines ran
     * @param source the source that the pipelines left, already checked for references to itself. It is not used again by the
     *               ingest service once this returns, apart from reading its {@code @timestamp}, so it may be kept but must
     *               not be changed.
     * @return the size in bytes of the source as it was written, which is not negative
     * @throws RuntimeException if the source cannot be written, which fails the document as a pipeline failing does
     */
    long write(IndexRequest request, Map<String, Object> source);
}
