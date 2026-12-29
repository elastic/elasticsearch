/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.openai.responses;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.completion.ReasoningDetail;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChoiceResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionChunkResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionMessageResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionToolCallResponse;
import org.elasticsearch.xpack.core.inference.results.completion.ChatCompletionUsageResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ASSISTANT_ROLE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.CHAT_COMPLETION_CHUNK_OBJECT;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.FUNCTION_TYPE;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ITEM_SEPARATOR;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.ResponsesFailure;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.finishReason;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.longValue;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.map;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.maps;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.reasoningDetails;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.string;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.toolCallId;
import static org.elasticsearch.xpack.inference.services.openai.responses.OpenAiResponsesOutput.usage;

/**
 * Converts Responses API stream events into Chat Completions chunks for one choice. Not thread safe: events of one
 * stream must be processed in order.
 * <p>
 * The Responses API sends everything twice: as deltas, then as a complete snapshot on the matching done event. The
 * deltas go out as they arrive, and a done event only supplies what never streamed. Reasoning details come from
 * {@code response.output_item.done}, because encrypted content exists only there. Function calls are tracked by
 * {@code output_index}, which every call event carries.
 * <p>
 * The stream ends with {@code response.completed} or {@code response.incomplete}. A failure, whether an error event or
 * {@code response.failed}, is thrown once, and events after the end or a failure are ignored.
 */
final class OpenAiResponsesStreamState {

    private static final Logger logger = LogManager.getLogger(OpenAiResponsesStreamState.class);

    private enum PartKind {
        TEXT,
        REFUSAL,
        SUMMARY,
        REASONING_TEXT;

        boolean isReasoning() {
            return this == SUMMARY || this == REASONING_TEXT;
        }
    }

    private record PartKey(PartKind kind, String itemId, long index) {}

    private static final class CallState {
        private final int index;
        private boolean argumentsSent;

        private CallState(int index, boolean argumentsSent) {
            this.index = index;
            this.argumentsSent = argumentsSent;
        }
    }

    /**
     * The fields of one chunk's delta, gathered while handling an event.
     */
    private static final class Delta {
        private String content;
        private String refusal;
        private String reasoning;
        private List<ReasoningDetail> reasoningDetails;
        private List<ChatCompletionToolCallResponse> toolCalls;

        private boolean isEmpty() {
            return content == null
                && refusal == null
                && reasoning == null
                && (reasoningDetails == null || reasoningDetails.isEmpty())
                && (toolCalls == null || toolCalls.isEmpty());
        }
    }

    private final String format;
    private final boolean exclude;

    private String responseId;
    private String model;
    private boolean roleSent;
    private final Set<PartKey> streamed = new HashSet<>();
    private int reasoningParts;
    private final Map<PartKind, String> lastItem = new HashMap<>();
    private final Map<Long, CallState> calls = new HashMap<>();
    private final Set<String> reasoningDone = new HashSet<>();
    private final Set<String> warnedEvents = new HashSet<>();
    private long nextDetailIndex;
    private boolean terminal;
    private boolean failed;
    private boolean unsupported;

    /**
     * @param format  the {@code format} label for reasoning details, which the request side replays
     * @param exclude drop reasoning text and summaries but keep encrypted reasoning, which replay needs
     */
    OpenAiResponsesStreamState(String format, boolean exclude) {
        this.format = format;
        this.exclude = exclude;
    }

    /**
     * Converts one event into the chunks to send, usually none or one. The terminal event yields the finish chunk and,
     * when the response has usage, a usage-only chunk.
     */
    List<ChatCompletionChunkResponse> process(Map<String, Object> event) throws ResponsesFailure {
        if (terminal || failed) {
            return List.of();
        }
        try {
            return handle(event);
        } catch (ResponsesFailure e) {
            failed = true;
            throw e;
        }
    }

    /**
     * Called when the upstream stream ends. A stream that ends before a terminal event was cut short, which must not
     * look like a clean finish.
     */
    void onStreamEnd() throws ResponsesFailure {
        if (terminal == false && failed == false) {
            failed = true;
            throw new ResponsesFailure(
                "stream_truncated",
                "OpenAI Responses stream ended before response.completed or response.incomplete"
            );
        }
    }

    boolean isTerminal() {
        return terminal;
    }

    private List<ChatCompletionChunkResponse> handle(Map<String, Object> event) throws ResponsesFailure {
        var type = string(event, "type");
        if (type == null) {
            return List.of();
        }
        return switch (type) {
            case "response.created", "response.in_progress" -> {
                var response = map(event, "response");
                if (response != null) {
                    noteResponse(response);
                }
                yield List.of();
            }
            case "response.output_item.added" -> {
                var item = map(event, "item");
                if (item != null && "function_call".equals(string(item, "type"))) {
                    yield callEvent(outputIndex(event), item);
                }
                yield List.of();
            }
            case "response.output_item.done" -> {
                var item = map(event, "item");
                yield item == null ? List.of() : itemDone(outputIndex(event), item);
            }
            case "response.output_text.delta" -> textDelta(partKey(PartKind.TEXT, event, "content_index"), string(event, "delta"));
            case "response.refusal.delta" -> textDelta(partKey(PartKind.REFUSAL, event, "content_index"), string(event, "delta"));
            case "response.reasoning_summary_text.delta" -> textDelta(
                partKey(PartKind.SUMMARY, event, "summary_index"),
                string(event, "delta")
            );
            case "response.reasoning_text.delta" -> textDelta(
                partKey(PartKind.REASONING_TEXT, event, "content_index"),
                string(event, "delta")
            );
            case "response.output_text.done" -> partDone(partKey(PartKind.TEXT, event, "content_index"), string(event, "text"));
            case "response.refusal.done" -> partDone(partKey(PartKind.REFUSAL, event, "content_index"), string(event, "refusal"));
            case "response.reasoning_summary_text.done" -> partDone(
                partKey(PartKind.SUMMARY, event, "summary_index"),
                string(event, "text")
            );
            case "response.reasoning_text.done" -> partDone(
                partKey(PartKind.REASONING_TEXT, event, "content_index"),
                string(event, "text")
            );
            case "response.function_call_arguments.delta" -> argumentsDelta(outputIndex(event), string(event, "delta"));
            case "response.completed", "response.incomplete" -> {
                var response = map(event, "response");
                yield finish(response == null ? Map.of() : response);
            }
            case "response.failed" -> {
                var response = map(event, "response");
                throw OpenAiResponsesOutput.failure(response == null ? null : map(response, "error"));
            }
            // The API reference puts code and message on the event itself, but the live API nests them in an error object.
            case "error" -> throw OpenAiResponsesOutput.failure(map(event, "error") != null ? map(event, "error") : event);
            default -> {
                // OpenAI sends keepalive frames during long reasoning phases. Other unknown events are logged once.
                if ("keepalive".equals(type) == false && warnedEvents.add(type)) {
                    logger.debug("Skipping unhandled OpenAI Responses stream event [{}]", type);
                }
                yield List.of();
            }
        };
    }

    private static long outputIndex(Map<String, Object> event) {
        var index = longValue(event, "output_index");
        return index == null ? 0 : index;
    }

    private static PartKey partKey(PartKind kind, Map<String, Object> event, String indexField) {
        var itemId = string(event, "item_id");
        var index = longValue(event, indexField);
        return new PartKey(kind, itemId == null ? "" : itemId, index == null ? 0 : index);
    }

    private List<ChatCompletionChunkResponse> itemDone(long outputIndex, Map<String, Object> item) throws ResponsesFailure {
        var delta = new Delta();
        var itemType = string(item, "type");
        var itemId = string(item, "id");
        switch (itemType == null ? "" : itemType) {
            case "reasoning" -> {
                if (itemId != null && reasoningDone.add(itemId) == false) {
                    return List.of();
                }
                var key = itemId == null ? "" : itemId;
                var content = maps(item, "content");
                for (int i = 0; i < content.size(); i++) {
                    fill(delta, new PartKey(PartKind.REASONING_TEXT, key, i), string(content.get(i), "text"));
                }
                var summary = maps(item, "summary");
                for (int i = 0; i < summary.size(); i++) {
                    fill(delta, new PartKey(PartKind.SUMMARY, key, i), string(summary.get(i), "text"));
                }
                delta.reasoningDetails = reasoningDetails(item, format, nextDetailIndex, exclude);
                nextDetailIndex += delta.reasoningDetails.size();
            }
            case "message" -> {
                var key = itemId == null ? "" : itemId;
                var parts = maps(item, "content");
                var hasSupportedPart = false;
                for (int i = 0; i < parts.size(); i++) {
                    var part = parts.get(i);
                    var partType = string(part, "type");
                    if ("output_text".equals(partType)) {
                        hasSupportedPart = true;
                        fill(delta, new PartKey(PartKind.TEXT, key, i), string(part, "text"));
                    } else if ("refusal".equals(partType)) {
                        hasSupportedPart = true;
                        fill(delta, new PartKey(PartKind.REFUSAL, key, i), string(part, "refusal"));
                    } else {
                        logger.debug("Skipping unsupported OpenAI Responses message content [{}]", partType);
                    }
                }
                if (parts.isEmpty() == false && hasSupportedPart == false) {
                    unsupported = true;
                }
            }
            case "function_call" -> {
                return callEvent(outputIndex, item);
            }
            default -> {
                logger.debug("Skipping unsupported OpenAI Responses output item [{}]", itemType);
                unsupported = true;
            }
        }
        return emit(delta, null, null);
    }

    /**
     * A function call not seen before starts with its id, type, name and any arguments, and must have an id and a name.
     * A known call is only given the arguments that never streamed.
     */
    private List<ChatCompletionChunkResponse> callEvent(long outputIndex, Map<String, Object> call) throws ResponsesFailure {
        var arguments = string(call, "arguments");
        var hasArguments = arguments != null && arguments.isEmpty() == false;
        var state = calls.get(outputIndex);
        var delta = new Delta();
        if (state == null) {
            var id = toolCallId(call);
            var name = string(call, "name");
            if (id == null || id.isEmpty()) {
                throw new ResponsesFailure(null, "OpenAI Responses function call [" + name + "] has neither an id nor a call_id");
            }
            if (name == null || name.isEmpty()) {
                throw new ResponsesFailure(null, "OpenAI Responses function call [" + id + "] has no name");
            }
            state = new CallState(calls.size(), hasArguments);
            calls.put(outputIndex, state);
            delta.toolCalls = List.of(
                new ChatCompletionToolCallResponse(
                    state.index,
                    id,
                    new ChatCompletionToolCallResponse.Function(hasArguments ? arguments : "", name),
                    FUNCTION_TYPE
                )
            );
        } else if (state.argumentsSent == false && hasArguments) {
            state.argumentsSent = true;
            delta.toolCalls = argumentsOnly(state, arguments);
        }
        return emit(delta, null, null);
    }

    private List<ChatCompletionChunkResponse> argumentsDelta(long outputIndex, @Nullable String text) {
        var state = calls.get(outputIndex);
        if (state == null || text == null || text.isEmpty()) {
            // Without output_item.added the call has no name yet. Its output_item.done starts it with the full arguments.
            return List.of();
        }
        state.argumentsSent = true;
        var delta = new Delta();
        delta.toolCalls = argumentsOnly(state, text);
        return emit(delta, null, null);
    }

    private static List<ChatCompletionToolCallResponse> argumentsOnly(CallState state, String arguments) {
        return List.of(
            new ChatCompletionToolCallResponse(state.index, null, new ChatCompletionToolCallResponse.Function(arguments, null), null)
        );
    }

    private List<ChatCompletionChunkResponse> textDelta(PartKey key, @Nullable String text) {
        var delta = new Delta();
        appendText(delta, key, text);
        return emit(delta, null, null);
    }

    /**
     * Supplies a part's text from its own done event when it streamed none, so it keeps its place in the output.
     */
    private List<ChatCompletionChunkResponse> partDone(PartKey key, @Nullable String snapshot) {
        var delta = new Delta();
        fill(delta, key, snapshot);
        return emit(delta, null, null);
    }

    private void fill(Delta delta, PartKey key, @Nullable String snapshot) {
        if (streamed.contains(key) == false) {
            appendText(delta, key, snapshot);
        }
    }

    /**
     * Adds text to the delta and marks its part as streamed. Excluded reasoning and empty text add nothing. Each
     * reasoning part, and each message item after the first, starts with a separator, as the non-streaming path joins them.
     */
    private void appendText(Delta delta, PartKey key, @Nullable String text) {
        if (text == null || text.isEmpty() || (key.kind().isReasoning() && exclude)) {
            return;
        }
        var started = streamed.add(key) == false;
        switch (key.kind()) {
            case TEXT, REFUSAL -> {
                var last = lastItem.get(key.kind());
                if (key.itemId().equals(last) == false) {
                    if (last != null) {
                        text = ITEM_SEPARATOR + text;
                    }
                    lastItem.put(key.kind(), key.itemId());
                }
                if (key.kind() == PartKind.TEXT) {
                    delta.content = delta.content == null ? text : delta.content + text;
                } else {
                    delta.refusal = delta.refusal == null ? text : delta.refusal + text;
                }
            }
            case SUMMARY, REASONING_TEXT -> {
                if (started == false) {
                    if (reasoningParts > 0) {
                        text = ITEM_SEPARATOR + text;
                    }
                    reasoningParts++;
                }
                delta.reasoning = delta.reasoning == null ? text : delta.reasoning + text;
            }
        }
    }

    private List<ChatCompletionChunkResponse> finish(Map<String, Object> response) throws ResponsesFailure {
        var reason = finishReason(response, calls.isEmpty() == false);
        // Nothing was sent, so the client would see an empty completion that stopped cleanly.
        if (unsupported && roleSent == false) {
            throw new ResponsesFailure(null, "OpenAI Responses output contained only unsupported items");
        }
        noteResponse(response);
        terminal = true;
        var chunks = new ArrayList<>(emit(new Delta(), reason, null));
        var usage = usage(response);
        if (usage != null) {
            chunks.add(chunk(List.of(), usage));
        }
        return chunks;
    }

    /**
     * Wraps a delta in a chunk for choice 0, adding the assistant role to the first chunk. An empty delta without a
     * finish reason emits nothing.
     */
    private List<ChatCompletionChunkResponse> emit(
        Delta delta,
        @Nullable String finishReason,
        @Nullable ChatCompletionUsageResponse usage
    ) {
        if (finishReason == null && delta.isEmpty()) {
            return List.of();
        }
        String role = null;
        if (roleSent == false) {
            role = ASSISTANT_ROLE;
            roleSent = true;
        }
        var message = new ChatCompletionMessageResponse(
            delta.content,
            delta.refusal,
            role,
            delta.toolCalls,
            delta.reasoning,
            delta.reasoningDetails == null || delta.reasoningDetails.isEmpty() ? null : delta.reasoningDetails
        );
        return List.of(chunk(List.of(new ChatCompletionChoiceResponse(message, finishReason, 0)), usage));
    }

    private ChatCompletionChunkResponse chunk(List<ChatCompletionChoiceResponse> choices, @Nullable ChatCompletionUsageResponse usage) {
        return new ChatCompletionChunkResponse(responseId, choices, model, CHAT_COMPLETION_CHUNK_OBJECT, usage);
    }

    private void noteResponse(Map<String, Object> response) {
        if (responseId == null) {
            responseId = string(response, "id");
        }
        if (model == null) {
            model = string(response, "model");
        }
    }
}
