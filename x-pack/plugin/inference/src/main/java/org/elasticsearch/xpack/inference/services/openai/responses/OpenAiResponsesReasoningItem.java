/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.partTexts;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.string;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.CONTENT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.ENCRYPTED_CONTENT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.ID_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.REASONING_TEXT_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.REASONING_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.SUMMARY_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.SUMMARY_TEXT_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TEXT_FIELD;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesRequestEntity.TYPE_FIELD;

/**
 * Carries Responses reasoning items in unified reasoning details. {@link #fromOutputItem} reads them from a response and
 * {@link #toInputItems} sends them back when the client replays the conversation. EIS follows the same rules in its
 * {@code reasoningitem} package, under the same names.
 */
final class OpenAiResponsesReasoningItem {

    private OpenAiResponsesReasoningItem() {}

    /**
     * Converts a reasoning output item to reasoning details:
     * <ul>
     *   <li>One text detail per raw reasoning part, then one summary detail per summary part, then one encrypted detail.</li>
     *   <li>Every detail carries the item id and {@code format}, which replay needs.</li>
     *   <li>{@code exclude} drops the text and summaries but keeps the encrypted detail, which replay also needs.</li>
     * </ul>
     */
    static List<ReasoningDetail> fromOutputItem(Map<String, Object> item, String format, long nextIndex, boolean exclude) {
        var id = string(item, "id");
        var details = new ArrayList<ReasoningDetail>();
        if (exclude == false) {
            for (var text : partTexts(item, "content")) {
                details.add(new ReasoningDetail.TextReasoningDetail(format, id, nextIndex + details.size(), text, null));
            }
            for (var summary : partTexts(item, "summary")) {
                details.add(new ReasoningDetail.SummaryReasoningDetail(format, id, nextIndex + details.size(), summary));
            }
        }
        var encrypted = string(item, "encrypted_content");
        if (encrypted != null && encrypted.isEmpty() == false) {
            details.add(new ReasoningDetail.EncryptedReasoningDetail(format, id, nextIndex + details.size(), encrypted));
        }
        return details;
    }

    /**
     * Converts reasoning details back to reasoning input items:
     * <ul>
     *   <li>Only details in {@code format} are replayed. Encrypted content is bound to the issuer that produced it.</li>
     *   <li>Details without an id are dropped.</li>
     *   <li>Details are grouped by item id, in the order each id first appears.</li>
     *   <li>An item is replayed only when it has encrypted content or raw reasoning text, because a summary alone is a
     *   paraphrase the model ignores.</li>
     * </ul>
     *
     * @return whether any item was written
     */
    static boolean toInputItems(XContentBuilder builder, @Nullable List<ReasoningDetail> details, String format) throws IOException {
        if (details == null || details.isEmpty()) {
            return false;
        }

        var items = new LinkedHashMap<String, ReasoningItem>();
        for (var detail : details) {
            if (Strings.isNullOrEmpty(detail.id()) || format.equals(detail.format()) == false) {
                continue;
            }
            var item = items.computeIfAbsent(detail.id(), id -> new ReasoningItem());
            switch (detail) {
                case ReasoningDetail.TextReasoningDetail text -> {
                    if (Strings.isNullOrEmpty(text.text()) == false) {
                        item.content.add(text.text());
                    }
                }
                case ReasoningDetail.SummaryReasoningDetail summary -> {
                    if (Strings.isNullOrEmpty(summary.summary()) == false) {
                        item.summary.add(summary.summary());
                    }
                }
                case ReasoningDetail.EncryptedReasoningDetail encrypted -> {
                    if (item.encryptedContent == null) {
                        item.encryptedContent = encrypted.data();
                    }
                }
            }
        }

        var wrote = false;
        for (Map.Entry<String, ReasoningItem> entry : items.entrySet()) {
            var item = entry.getValue();
            if (item.encryptedContent == null && item.content.isEmpty()) {
                continue;
            }
            builder.startObject();
            builder.field(TYPE_FIELD, REASONING_TYPE);
            builder.field(ID_FIELD, entry.getKey());
            builder.startArray(SUMMARY_FIELD);
            for (var summary : item.summary) {
                builder.startObject().field(TYPE_FIELD, SUMMARY_TEXT_TYPE).field(TEXT_FIELD, summary).endObject();
            }
            builder.endArray();
            if (item.content.isEmpty() == false) {
                builder.startArray(CONTENT_FIELD);
                for (var text : item.content) {
                    builder.startObject().field(TYPE_FIELD, REASONING_TEXT_TYPE).field(TEXT_FIELD, text).endObject();
                }
                builder.endArray();
            }
            if (item.encryptedContent != null) {
                builder.field(ENCRYPTED_CONTENT_FIELD, item.encryptedContent);
            }
            builder.endObject();
            wrote = true;
        }
        return wrote;
    }

    private static final class ReasoningItem {
        private final List<String> content = new ArrayList<>();
        private final List<String> summary = new ArrayList<>();
        private String encryptedContent;
    }
}
