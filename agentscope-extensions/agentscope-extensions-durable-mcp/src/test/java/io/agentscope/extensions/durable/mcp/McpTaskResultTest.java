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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.modelcontextprotocol.spec.McpSchema;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpTaskResultTest {
    private static final String ID = "opaque-task-id";

    private static ObjectNode task(String status) {
        return ((ObjectNode)
                        DurableJson.parse(
                                """
                                {
                                    "resultType":"complete",
                                    "createdAt":"2026-07-28T10:00:00Z",
                                    "lastUpdatedAt":"2026-07-28T10:01:00Z",
                                    "ttlMs":null
                                }
                                """))
                .put("taskId", ID)
                .put("status", status);
    }

    @Test
    void directToolResultKeepsContentStructuredValuesAndMetadata() {
        var response =
                DurableJson.parse(
                        """
                        {
                            "resultType":"complete",
                            "content":[{"type":"text","text":"private payload"}],
                            "structuredContent":[1,2],
                            "_meta":{"version":"v1"}
                        }
                        """);
        var direct =
                assertInstanceOf(McpTaskResult.Immediate.class, McpTaskResult.parseCall(response));
        var text = assertInstanceOf(McpSchema.TextContent.class, direct.result().content().get(0));
        assertEquals("private payload", text.text());
        assertEquals(List.of(1, 2), direct.result().structuredContent());
        assertEquals("v1", direct.result().meta().get("version"));
        assertFalse(direct.toString().contains("private payload"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"working", "input_required", "completed", "failed", "cancelled"})
    void creationDoesNotRequireOrAssumeFinalDetails(String status) {
        var response =
                task(status).put("resultType", "task").put("statusMessage", "private detail");
        var created =
                assertInstanceOf(McpTaskResult.Created.class, McpTaskResult.parseCall(response));
        var seed = created.task();
        assertEquals(ID, seed.taskId());
        assertEquals(status, seed.status());
        assertEquals(Instant.parse("2026-07-28T10:00:00Z"), seed.createdAt());
        assertEquals(Instant.parse("2026-07-28T10:01:00Z"), seed.lastUpdatedAt());
        assertEquals("private detail", seed.statusMessage());
        assertNull(seed.ttlMs());
        assertNull(seed.pollIntervalMs());
        assertNull(seed.result());
        assertFalse(created.toString().contains(ID));
        assertFalse(created.toString().contains("private detail"));
    }

    @Test
    void completeRpcCanStillDescribeWorkingOrWaitingTasks() {
        var response = task("working").put("pollIntervalMs", 5000).put("ttlMs", 60000);
        var running = McpTaskResult.parseGet(response, ID);
        assertEquals("working", running.status());
        assertEquals(5000L, running.pollIntervalMs());
        assertEquals(60000L, running.ttlMs());

        response.put("status", "input_required");
        var inputs = response.putObject("inputRequests");
        inputs.putObject("question").put("method", "roots/list");
        var waiting = McpTaskResult.parseGet(response, ID);
        inputs.removeAll();
        assertEquals("roots/list", waiting.inputRequests().at("/question/method").textValue());
        assertEquals("cancelled", McpTaskResult.parseGet(task("cancelled"), ID).status());
    }

    @Test
    void toolErrorBelongsToACompletedTaskAndProtocolErrorToAFailedTask() {
        var completed = task("completed");
        var nested = completed.putObject("result").put("isError", true);
        nested.putArray("content");
        nested.putObject("structuredContent").put("code", "retry_later");
        var tool = McpTaskResult.parseGet(completed, ID);
        assertTrue(tool.result().isError());
        assertNull(tool.error());
        assertEquals(
                "retry_later",
                DurableJson.value(tool.result().structuredContent()).path("code").textValue());

        var failed = task("failed");
        failed.putObject("error").put("code", -32603).put("message", "private detail");
        var protocol = McpTaskResult.parseGet(failed, ID);
        assertEquals(-32603, protocol.error().path("code").intValue());
        assertNull(protocol.result());
        assertFalse(protocol.toString().contains("private detail"));
    }

    @Test
    void controlAcknowledgementsCannotBeInterpretedAsTaskState() {
        var ack =
                DurableJson.parse(
                        """
                        {"resultType":"complete","_meta":{}}
                        """);
        McpTaskResult.validateAck(ack);
        assertThrows(DurableException.class, () -> McpTaskResult.validateAck(task("cancelled")));
        assertThrows(
                DurableException.class, () -> McpTaskResult.validateAck(DurableJson.parse("{}")));
        assertThrows(DurableException.class, () -> McpTaskResult.parseGet(ack, ID));
    }

    @Test
    void rejectWrongIdentityUnknownStatusOrInconsistentDetails() {
        var wrong =
                assertThrows(
                        DurableException.class,
                        () -> McpTaskResult.parseGet(task("working"), "wrong-id"));
        assertFalse(wrong.getMessage().contains(ID));
        assertFalse(wrong.getMessage().contains("wrong-id"));
        var missingTtl = task("working");
        missingTtl.remove("ttlMs");
        var mixed = task("cancelled");
        mixed.putObject("result").putArray("content");
        var invalidError = task("failed");
        invalidError.putObject("error").put("code", "12").put("message", "error");
        for (var response :
                List.of(
                        task("working").put("resultType", "task"),
                        task("other"),
                        task("completed"),
                        task("failed"),
                        task("input_required"),
                        task("working").put("createdAt", "invalid"),
                        task("working").put("ttlMs", -1),
                        task("working").put("pollIntervalMs", 0.5),
                        task("working").put("ttlMs", Long.MAX_VALUE),
                        missingTtl,
                        mixed,
                        invalidError)) {
            assertThrows(DurableException.class, () -> McpTaskResult.parseGet(response, ID));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "{\"resultType\":\"task\",\"task\":{}}",
                "{\"resultType\":\"complete\"}",
                "{\"resultType\":\"input_required\",\"content\":[]}",
                "{\"resultType\":\"complete\",\"content\":[],\"isError\":\"true\"}",
                "{\"resultType\":\"complete\",\"content\":[{\"type\":\"private detail\"}]}"
            })
    void malformedToolResponsesDoNotLeakServerData(String json) {
        var error =
                assertThrows(
                        DurableException.class,
                        () -> McpTaskResult.parseCall(DurableJson.parse(json)));
        assertEquals(DurableException.Code.INCOMPATIBLE, error.code());
        assertFalse(error.getMessage().contains("private detail"));
        assertNull(error.getCause());
    }
}
