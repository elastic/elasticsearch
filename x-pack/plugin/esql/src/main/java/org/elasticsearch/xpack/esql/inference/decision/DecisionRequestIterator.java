/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference.decision;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.inference.DecisionRequest;
import org.elasticsearch.inference.InferenceStringGroup;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.inference.InferenceContext;
import org.elasticsearch.xpack.core.inference.action.DecisionAction;
import org.elasticsearch.xpack.esql.inference.InferenceOperator.BulkInferenceRequestItem;
import org.elasticsearch.xpack.esql.inference.InferenceOperator.BulkInferenceRequestItemIterator;
import org.elasticsearch.xpack.esql.inference.InputTextReader;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.elasticsearch.xpack.esql.inference.InferenceService.ESQL_PRODUCT_USE_CASE;

/**
 * One {@link DecisionAction.Request} per row. A single input field is sent as text, several as a JSON object keyed by
 * field name. A null or blank input makes no request.
 */
class DecisionRequestIterator implements BulkInferenceRequestItemIterator {

    private final String inferenceId;
    private final Map<String, Object> taskSettings;
    private final TimeValue timeout;
    private final InputReader inputReader;
    private final int size;
    private final BulkInferenceRequestItem.PositionValueCountsBuilder positionValueCounts = BulkInferenceRequestItem
        .positionValueCountsBuilder();

    private int currentPos = 0;

    DecisionRequestIterator(String inferenceId, Map<String, Object> taskSettings, TimeValue timeout, InputReader inputReader) {
        this.inferenceId = inferenceId;
        this.taskSettings = taskSettings;
        this.timeout = timeout;
        this.inputReader = inputReader;
        this.size = inputReader.positionCount();
    }

    @Override
    public boolean hasNext() {
        return currentPos < size;
    }

    @Override
    public BulkInferenceRequestItem next() {
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }
        String input = inputReader.read(currentPos++);
        positionValueCounts.reset();
        if (Strings.isNullOrBlank(input)) {
            positionValueCounts.addValue(0);
            return new BulkInferenceRequestItem(null, positionValueCounts);
        }
        positionValueCounts.addValue(1);
        var request = new DecisionAction.Request(
            inferenceId,
            new DecisionRequest(new InferenceStringGroup(input), taskSettings),
            new InferenceContext(ESQL_PRODUCT_USE_CASE),
            timeout
        );
        return new BulkInferenceRequestItem(request, positionValueCounts);
    }

    @Override
    public int estimatedSize() {
        return size;
    }

    @Override
    public void close() {
        Releasables.closeExpectNoException(inputReader);
    }

    static Map<String, Object> taskSettings(DecisionQuestions questions) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            builder.field(DecisionQuestions.QUESTIONS_FIELD, questions);
            builder.endObject();
            return XContentHelper.convertToMap(BytesReference.bytes(builder), true, XContentType.JSON).v2();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    interface InputReader extends Releasable {
        int positionCount();

        String read(int position);
    }

    static class TextInputReader implements InputReader {
        private final InputTextReader reader;
        private final int positionCount;

        TextInputReader(BytesRefBlock block) {
            this.reader = new InputTextReader(block);
            this.positionCount = block.getPositionCount();
        }

        @Override
        public int positionCount() {
            return positionCount;
        }

        @Override
        public String read(int position) {
            return reader.readText(position);
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(reader);
        }
    }

    static class JsonInputReader implements InputReader {
        private final List<String> names;
        private final InputTextReader[] readers;
        private final int positionCount;

        JsonInputReader(List<String> names, BytesRefBlock[] blocks) {
            assert names.size() == blocks.length;
            this.names = names;
            this.readers = new InputTextReader[blocks.length];
            for (int i = 0; i < blocks.length; i++) {
                readers[i] = new InputTextReader(blocks[i]);
            }
            this.positionCount = blocks[0].getPositionCount();
        }

        @Override
        public int positionCount() {
            return positionCount;
        }

        @Override
        public String read(int position) {
            String[] values = new String[readers.length];
            boolean empty = true;
            for (int i = 0; i < readers.length; i++) {
                values[i] = readers[i].readText(position);
                empty &= Strings.isNullOrBlank(values[i]);
            }
            if (empty) {
                return null;
            }
            try (XContentBuilder builder = JsonXContent.contentBuilder()) {
                builder.startObject();
                for (int i = 0; i < readers.length; i++) {
                    builder.field(names.get(i), values[i]);
                }
                builder.endObject();
                return Strings.toString(builder);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(readers);
        }
    }

    record Factory(
        String inferenceId,
        Map<String, Object> taskSettings,
        TimeValue timeout,
        List<String> inputNames,
        List<ExpressionEvaluator> inputEvaluators
    ) implements BulkInferenceRequestItemIterator.Factory {

        @Override
        public BulkInferenceRequestItemIterator create(Page inputPage) {
            return new DecisionRequestIterator(inferenceId, taskSettings, timeout, inputReader(inputPage));
        }

        private InputReader inputReader(Page page) {
            if (inputEvaluators.size() == 1) {
                return new TextInputReader((BytesRefBlock) inputEvaluators.getFirst().eval(page));
            }
            BytesRefBlock[] blocks = new BytesRefBlock[inputEvaluators.size()];
            boolean success = false;
            try {
                for (int i = 0; i < blocks.length; i++) {
                    blocks[i] = (BytesRefBlock) inputEvaluators.get(i).eval(page);
                }
                InputReader reader = new JsonInputReader(inputNames, blocks);
                success = true;
                return reader;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(blocks);
                }
            }
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(inputEvaluators);
        }
    }
}
