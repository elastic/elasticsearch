/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference.decision;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.core.inference.results.DecisionResults;
import org.elasticsearch.xpack.esql.inference.InferenceOperator.BulkInferenceResponseItem;
import org.elasticsearch.xpack.esql.inference.InferenceOperator.OutputBuilder;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;

import java.util.List;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;

/** Appends one block per {@link Decision.OutputColumn}; a row or question without an answer gets null. */
class DecisionOutputBuilder implements OutputBuilder {

    private final BlockFactory blockFactory;
    private final List<Decision.OutputColumn> columns;

    DecisionOutputBuilder(BlockFactory blockFactory, List<Decision.OutputColumn> columns) {
        this.blockFactory = blockFactory;
        this.columns = columns;
    }

    @Override
    public Page buildOutputPage(Page inputPage, List<BulkInferenceResponseItem> responses) {
        int positionCount = inputPage.getPositionCount();
        Block.Builder[] builders = new Block.Builder[columns.size()];
        Block[] blocks = new Block[columns.size()];
        try {
            for (int c = 0; c < builders.length; c++) {
                builders[c] = switch (columns.get(c).dataType()) {
                    case DOUBLE -> blockFactory.newDoubleBlockBuilder(positionCount);
                    case KEYWORD -> blockFactory.newBytesRefBlockBuilder(positionCount);
                    default -> throw new IllegalStateException("unexpected output type [" + columns.get(c).dataType() + "]");
                };
            }
            for (BulkInferenceResponseItem response : responses) {
                DecisionResults results = extractResults(response);
                for (int valueCount : response.positionValueCounts()) {
                    assert valueCount <= 1 : "a row is a single decision request";
                    for (int c = 0; c < builders.length; c++) {
                        appendAnswer(builders[c], columns.get(c), valueCount == 0 ? null : results);
                    }
                }
            }
            for (int c = 0; c < builders.length; c++) {
                blocks[c] = builders[c].build();
            }
            Page output = inputPage.appendBlocks(blocks);
            blocks = null;
            return output;
        } finally {
            Releasables.closeExpectNoException(builders);
            if (blocks != null) {
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    private static void appendAnswer(Block.Builder builder, Decision.OutputColumn column, DecisionResults results) {
        DecisionResults.Answer answer = results == null ? null : results.answers().get(column.question());
        if (answer == null) {
            builder.appendNull();
            return;
        }
        if (answer.type() != column.type()) {
            throw new IllegalStateException(
                format("Answer to question [{}] has type [{}] but expected [{}]", column.question(), answer.type(), column.type())
            );
        }
        switch (answer) {
            case DecisionResults.PredicateAnswer predicate -> ((DoubleBlock.Builder) builder).appendDouble(predicate.probability());
            case DecisionResults.ChoiceAnswer choice -> {
                if (column.confidence()) {
                    ((DoubleBlock.Builder) builder).appendDouble(choice.confidence());
                } else {
                    ((BytesRefBlock.Builder) builder).appendBytesRef(new BytesRef(choice.choice()));
                }
            }
            case DecisionResults.ScoreAnswer score -> ((DoubleBlock.Builder) builder).appendDouble(
                column.confidence() ? score.confidence() : score.score()
            );
        }
    }

    private static DecisionResults extractResults(BulkInferenceResponseItem response) {
        if (response == null || response.inferenceResponse() == null) {
            return null;
        }
        if (response.inferenceResponse().getResults() instanceof DecisionResults results) {
            return results;
        }
        throw new IllegalStateException(
            format(
                "Inference result has wrong type. Got [{}] while expecting [{}]",
                response.inferenceResponse().getResults().getClass().getName(),
                DecisionResults.class.getName()
            )
        );
    }
}
