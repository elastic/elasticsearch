/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static java.util.Collections.singletonList;
import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/**
 * This class represents a group of one or more {@link InferenceString} which will produce a single embedding when passed to an embedding
 * provider. It is also used by {@link DecisionRequest} for the parts of the single input that decisions are made about.
 * Conceptually, this object is equivalent to a "content" object in the embedding request, e.g.
 * <pre>
 * "input": {
 *   "content": [
 *     {"type": "text", "format": "text", "value": "text input"},
 *     {"type": "image", "format": "base64", "value": "data:image/png;base64,..."}
 *   ]
 * }
 * </pre>
 */
public final class InferenceStringGroup implements Accountable, Writeable, ToXContentObject {
    public static final String CONTENT_FIELD = "content";

    /**
     * The {@link DataType}s that can be used as embedding inputs. {@link DataType#HTML} is excluded, as it is only meant to be used as a
     * {@link TaskType#DOCUMENT_EXTRACTION} input.
     */
    public static final Set<DataType> SUPPORTED_EMBEDDING_DATA_TYPES = Collections.unmodifiableSet(
        EnumSet.of(DataType.TEXT, DataType.IMAGE, DataType.AUDIO, DataType.VIDEO, DataType.PDF)
    );

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<InferenceStringGroup, Void> PARSER = new ConstructingObjectParser<>(
        InferenceStringGroup.class.getSimpleName(),
        args -> {
            List<InferenceString> inferenceStrings = (List<InferenceString>) args[0];
            if (inferenceStrings.isEmpty()) {
                throw new XContentParseException(Strings.format("[%s] field cannot be an empty array", CONTENT_FIELD));
            }
            return new InferenceStringGroup(inferenceStrings);
        }
    );

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(InferenceStringGroup.class);

    static {
        // Not InferenceString.PARSER, which silently drops an entry that is not an object when it is followed by one
        PARSER.declareObjectArray(
            constructorArg(),
            (parser, context) -> InferenceString.parseObject(parser),
            new ParseField(CONTENT_FIELD)
        );
    }

    private final List<InferenceString> inferenceStrings;
    private final boolean containsNonTextEntry;
    private final boolean containsPdfEntry;

    /**
     * @param inferenceStrings the list of {@link InferenceString} which should result in generating a single embedding vector
     * @throws IllegalArgumentException if the list is empty or any input has a {@link DataType} outside
     *                                  {@link #SUPPORTED_EMBEDDING_DATA_TYPES}
     */
    public InferenceStringGroup(List<InferenceString> inferenceStrings) {
        this.inferenceStrings = Objects.requireNonNull(inferenceStrings);
        if (this.inferenceStrings.isEmpty()) {
            throw new IllegalArgumentException("InferenceStringGroup constructor argument cannot be an empty list");
        }
        boolean nonTextEntryFound = false;
        boolean pdfEntryFound = false;
        for (InferenceString inferenceString : inferenceStrings) {
            if (SUPPORTED_EMBEDDING_DATA_TYPES.contains(inferenceString.dataType()) == false) {
                throw new IllegalArgumentException(
                    Strings.format(
                        "Data type [%s] is not supported for embedding inputs, supported data types are %s",
                        inferenceString.dataType(),
                        SUPPORTED_EMBEDDING_DATA_TYPES
                    )
                );
            }
            nonTextEntryFound |= inferenceString.isNonText();
            pdfEntryFound |= inferenceString.isPdf();
        }
        containsNonTextEntry = nonTextEntryFound;
        containsPdfEntry = pdfEntryFound;
    }

    public InferenceStringGroup(StreamInput in) throws IOException {
        this(in.readCollectionAsImmutableList(InferenceString::new));
    }

    public InferenceStringGroup(InferenceString input) {
        this(singletonList(input));
    }

    // Convenience constructor for the common use case of a single text input
    public InferenceStringGroup(String input) {
        this(singletonList(InferenceString.ofText(input)));
    }

    public List<InferenceString> inferenceStrings() {
        return inferenceStrings;
    }

    public boolean containsNonTextEntry() {
        return containsNonTextEntry;
    }

    public boolean containsPdfEntry() {
        return containsPdfEntry;
    }

    public int size() {
        return inferenceStrings.size();
    }

    public boolean containsMultipleInferenceStrings() {
        return size() > 1;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeCollection(inferenceStrings);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(CONTENT_FIELD, inferenceStrings);
        builder.endObject();
        return builder;
    }

    public static InferenceStringGroup parse(XContentParser parser) throws IOException {
        return InferenceStringGroup.PARSER.apply(parser, null);
    }

    public InferenceString value() {
        assertSingleElement();
        return inferenceStrings.getFirst();
    }

    public String textValue() {
        assertSingleElement();
        return InferenceString.textValue(inferenceStrings.getFirst());
    }

    private void assertSingleElement() {
        assert size() == 1 : "Multiple-input InferenceStringGroup used in code path expecting a single input.";
    }

    /**
     * Converts a list of {@link InferenceStringGroup} to an equally-sized list of {@link InferenceString}.
     * <p>
     * <b>
     * This method should only be called in code paths that do not handle grouped embedding inputs, i.e. code paths that expect to generate
     * one embedding per input rather than one embedding for multiple inputs.
     * </b>
     * @param inferenceStringGroups the list of {@link InferenceStringGroup} to convert
     * @return a list of {@link InferenceString}
     */
    public static List<InferenceString> toInferenceStringList(List<InferenceStringGroup> inferenceStringGroups) {
        return inferenceStringGroups.stream().map(InferenceStringGroup::value).toList();
    }

    /**
     * Converts a list of {@link InferenceStringGroup} to an equally-sized list of {@link String}.
     * <p>
     * <b>
     * This method should only be called in code paths that both do not handle grouped embedding inputs AND that do not deal with
     * multimodal inputs, i.e. code paths that expect to generate one embedding per input rather than one embedding for multiple inputs,
     * AND where all inputs are guaranteed to be raw text.
     * </b>
     * @param inferenceStringGroups the list of {@link InferenceStringGroup} to convert
     * @return a list of {@link InferenceString}
     */
    public static List<String> toStringList(List<InferenceStringGroup> inferenceStringGroups) {
        return inferenceStringGroups.stream().map(InferenceStringGroup::textValue).toList();
    }

    /**
     * Method used to determine if a list of {@link InferenceStringGroup} contains any {@link InferenceString} that represent a non-text
     * value
     *
     * @param inferenceStringGroups the list of {@link InferenceStringGroup} to check
     * @return true if the input list contains any non-text values, false otherwise
     */
    public static boolean containsNonTextEntry(List<InferenceStringGroup> inferenceStringGroups) {
        return inferenceStringGroups.stream().anyMatch(InferenceStringGroup::containsNonTextEntry);
    }

    /**
     * Method used to determine if a list of {@link InferenceStringGroup} contains any with more than one {@link InferenceString} in them
     *
     * @param inferenceStringGroups the list of {@link InferenceStringGroup} to check
     * @return the index of the first {@link InferenceStringGroup} found to contain more than one {@link InferenceString}, or null if no
     * elements in the list contain more than one {@link InferenceString}
     */
    public static Integer indexContainingMultipleInferenceStrings(List<InferenceStringGroup> inferenceStringGroups) {
        for (int i = 0; i < inferenceStringGroups.size(); i++) {
            InferenceStringGroup inferenceStringGroup = inferenceStringGroups.get(i);
            if (inferenceStringGroup.containsMultipleInferenceStrings()) {
                return i;
            }
        }
        return null;
    }

    @Override
    public long ramBytesUsed() {
        return SHALLOW_SIZE + RamUsageEstimator.sizeOfCollection(inferenceStrings());
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) return true;
        if (obj == null || obj.getClass() != this.getClass()) return false;
        var that = (InferenceStringGroup) obj;
        return Objects.equals(this.inferenceStrings, that.inferenceStrings);
    }

    @Override
    public int hashCode() {
        return Objects.hash(inferenceStrings);
    }

    @Override
    public String toString() {
        return "InferenceStringGroup[" + "inferenceStrings=" + inferenceStrings + ']';
    }

}
