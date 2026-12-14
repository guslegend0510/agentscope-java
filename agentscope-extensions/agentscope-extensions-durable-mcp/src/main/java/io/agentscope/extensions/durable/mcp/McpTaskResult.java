/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.agentscope.extensions.durable.mcp;

import com.fasterxml.jackson.databind.JsonNode;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.modelcontextprotocol.spec.McpSchema;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/** Decodes the MCP Tasks extension before the ordinary tool decoder can discard a task handle. */
sealed interface McpTaskResult {
    record Immediate(McpSchema.CallToolResult result) implements McpTaskResult {
        @Override
        public String toString() {
            return "Immediate[redacted]";
        }
    }

    record Created(Task task) implements McpTaskResult {}

    record Task(
            String taskId,
            String status,
            Instant createdAt,
            Instant lastUpdatedAt,
            Long ttlMs,
            Long pollIntervalMs,
            String statusMessage,
            McpSchema.CallToolResult result,
            JsonNode error,
            JsonNode inputRequests) {
        @Override
        public String toString() {
            return "Task[status=" + status + "]";
        }
    }

    static McpTaskResult parseCall(JsonNode result) {
        return switch (resultType(result)) {
            case "complete" -> new Immediate(toolResult(result));
            case "task" -> new Created(task(result, false));
            default -> throw invalid();
        };
    }

    static Task parseGet(JsonNode result, String expectedTaskId) {
        if (!"complete".equals(resultType(result))
                || !text(result, "taskId").equals(expectedTaskId)) throw invalid();
        return task(result, true);
    }

    static void validateAck(JsonNode result) {
        if (!"complete".equals(resultType(result))
                || result.size() != (result.has("_meta") ? 2 : 1)) throw invalid();
    }

    private static String resultType(JsonNode value) {
        if (value == null
                || !value.isObject()
                || value.has("_meta") && !value.path("_meta").isObject()) throw invalid();
        return text(value, "resultType");
    }

    private static Task task(JsonNode value, boolean detailed) {
        String id = text(value, "taskId");
        if (id.isBlank() || id.chars().anyMatch(Character::isISOControl)) throw invalid();
        String status = text(value, "status");
        switch (status) {
            case "working", "input_required", "completed", "failed", "cancelled" -> {}
            default -> throw invalid();
        }

        // Even a terminal creation receipt is only a seed. Only tasks/get carries the outcome.
        McpSchema.CallToolResult result = null;
        JsonNode error = null;
        JsonNode inputs = null;
        if (detailed) {
            if (value.has("result") != status.equals("completed")
                    || value.has("error") != status.equals("failed")
                    || value.has("inputRequests") != status.equals("input_required"))
                throw invalid();
            if (value.has("result")) result = toolResult(value.get("result"));
            if (value.has("error")) {
                error = value.get("error");
                if (!error.path("code").isIntegralNumber() || !error.path("message").isTextual())
                    throw invalid();
                error = error.deepCopy();
            }
            if (value.has("inputRequests")) {
                inputs = value.get("inputRequests");
                if (!inputs.isObject() || inputs.isEmpty()) throw invalid();
                for (var request : inputs)
                    if (!request.path("method").isTextual()
                            || request.path("method").asText().isBlank()) throw invalid();
                inputs = inputs.deepCopy();
            }
        }
        return new Task(
                id,
                status,
                timestamp(value, "createdAt"),
                timestamp(value, "lastUpdatedAt"),
                value.path("ttlMs").isNull() ? null : millis(value.path("ttlMs")),
                value.has("pollIntervalMs") ? millis(value.get("pollIntervalMs")) : null,
                value.has("statusMessage") ? text(value, "statusMessage") : null,
                result,
                error,
                inputs);
    }

    private static McpSchema.CallToolResult toolResult(JsonNode value) {
        // Nested CallToolResult examples omit the outer RPC discriminator.
        if (value.has("resultType") && !"complete".equals(resultType(value))
                || !value.path("content").isArray()
                || value.has("isError") && !value.path("isError").isBoolean()
                || value.has("_meta") && !value.path("_meta").isObject()) throw invalid();
        for (var item : value.path("content"))
            if (!item.isObject() || !item.path("type").isTextual()) throw invalid();
        try {
            return DurableJson.convert(value, McpSchema.CallToolResult.class);
        } catch (RuntimeException malformed) {
            // SDK decoding exceptions can contain the raw payload.
            throw invalid();
        }
    }

    private static String text(JsonNode value, String key) {
        if (!value.path(key).isTextual()) throw invalid();
        return value.get(key).textValue();
    }

    private static Instant timestamp(JsonNode value, String key) {
        try {
            return Instant.parse(text(value, key));
        } catch (DateTimeParseException malformed) {
            throw invalid();
        }
    }

    private static long millis(JsonNode value) {
        if (!value.isIntegralNumber()
                || !value.canConvertToLong()
                || value.longValue() < 0
                || value.longValue() > 9_007_199_254_740_991L) throw invalid();
        return value.longValue();
    }

    private static DurableException invalid() {
        return new DurableException(
                DurableException.Code.INCOMPATIBLE, "Invalid MCP task response");
    }
}
