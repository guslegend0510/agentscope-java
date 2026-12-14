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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableTypes.ExecutionRequest;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.ToolBinding;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class McpTaskClientTest {
    private static final String DISCOVER =
            """
            {"resultType":"complete","supportedVersions":["2026-07-28"],"ttlMs":0,"cacheScope":"private",
             "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}}}
            """;
    private static final String LIST =
            """
            {"resultType":"complete","ttlMs":0,"cacheScope":"private","tools":[{
              "name":"report","description":"Generate report","annotations":{"readOnlyHint":false},
              "inputSchema":{"type":"object","required":["region"],
                "properties":{"region":{"type":"string","x-mcp-header":"Region"}}},
              "outputSchema":{"type":"object"},
              "_meta":{"io.agentscope.durable/execution":{"version":1,"queryTool":"private_lookup"}}
            }]}
            """;
    private static final String RECEIPT =
            """
            {"resultType":"task","taskId":"remote-1","status":"working","ttlMs":60000,
             "createdAt":"2026-07-28T12:00:00Z","lastUpdatedAt":"2026-07-28T12:00:00Z"}
            """;
    private static final String ACK = "{\"resultType\":\"complete\"}";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private record Request(JsonNode body, Headers headers) {}

    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final Queue<String> replies = new ConcurrentLinkedQueue<>();
    private HttpServer server;
    private URI endpoint;
    private McpTaskClient client;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/mcp");
        server.createContext("/", this::answer);
        server.start();
        client = client(endpoint, "principal", TIMEOUT);
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private static McpTaskClient client(URI uri, String principal, Duration timeout) {
        return new McpTaskClient(uri, "tenant", principal, "Bearer test-only", timeout);
    }

    private void answer(HttpExchange exchange) throws IOException {
        var request =
                DurableJson.parse(
                        new String(
                                exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
        requests.add(new Request(request, exchange.getRequestHeaders()));
        var reply = replies.poll();
        if ("stall".equals(reply)) return; // No bytes until the client times out.
        try (exchange) {
            if (reply == null || reply.equals("disconnect")) return;
            var envelope =
                    Map.of(
                            "jsonrpc",
                            "2.0",
                            "id",
                            reply.equals("wrong-id") ? "other" : request.get("id"),
                            "result",
                            reply.startsWith("{")
                                    ? DurableJson.parse(reply)
                                    : DurableJson.parse(ACK));
            var body = DurableJson.value(envelope);
            int status = 200;
            if ("redirect".equals(reply) || "unauthorized".equals(reply)) {
                status = reply.equals("redirect") ? 307 : 401;
                exchange.getResponseHeaders()
                        .set("Location", endpoint.resolve("/redirected").toString());
                body = DurableJson.value("private-server-data");
            } else if ("missing-capability".equals(reply)) {
                body =
                        DurableJson.value(
                                Map.of(
                                        "jsonrpc",
                                        "2.0",
                                        "id",
                                        request.get("id"),
                                        "error",
                                        Map.of("code", -32021, "message", "private-server-data")));
            }
            var bytes = body.toString().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private ToolBinding bind() {
        replies.addAll(List.of(DISCOVER, LIST));
        var binding = client.bind("alias", "v1", "report").block();
        requests.clear();
        return binding;
    }

    private static ExecutionRequest request(ToolBinding binding, String tenant, JsonNode args) {
        return new ExecutionRequest(
                "execution",
                new ThreadKey(new SessionKey(tenant, "session"), "main"),
                "turn",
                binding.call("call", args));
    }

    private static ExecutionRequest request(ToolBinding binding) {
        return request(binding, "tenant", DurableJson.value(Map.of("region", "west")));
    }

    private List<String> methods() {
        return requests.stream().map(r -> r.body().path("method").asText()).toList();
    }

    @Test
    void usesOneExplicitProtocolAndKeepsControlsOnTheOriginalServer() {
        var binding = bind();
        assertFalse(binding.target().has("kind"));
        assertFalse(binding.target().has("recoveryTools"));
        assertFalse(binding.target().toString().contains("test-only"));
        assertTrue(binding.target().at("/descriptor/annotations/readOnlyHint").isBoolean());
        assertEquals("object", binding.schema().at("/outputSchema/type").asText());
        assertThrows(
                DurableException.class, () -> new McpExecutor(binding, ignored -> null, TIMEOUT));
        replies.addAll(
                List.of(
                        DISCOVER,
                        LIST,
                        RECEIPT,
                        RECEIPT.replace("\"task\"", "\"complete\""),
                        ACK,
                        ACK));
        var created =
                assertInstanceOf(
                        McpTaskResult.Created.class,
                        client.call(binding, request(binding)).block());
        String id = created.task().taskId();
        assertEquals("remote-1", id);
        assertEquals("working", client.get(binding, id).block().status());
        var responses =
                DurableJson.parse("{\"q1\":{\"action\":\"accept\",\"content\":{\"unit\":\"kg\"}}}");
        client.update(binding, id, responses).block();
        client.cancel(binding, id).block();
        assertEquals(
                List.of(
                        "server/discover",
                        "tools/list",
                        "tools/call",
                        "tasks/get",
                        "tasks/update",
                        "tasks/cancel"),
                methods());
        for (var request : requests) {
            var headers = request.headers();
            var params = request.body().path("params");
            var meta = params.path("_meta");
            assertEquals("Bearer test-only", headers.getFirst("Authorization"));
            assertEquals("2026-07-28", headers.getFirst("Mcp-Protocol-Version"));
            assertEquals(
                    "2026-07-28", meta.path("io.modelcontextprotocol/protocolVersion").asText());
            assertTrue(
                    meta.path("io.modelcontextprotocol/clientCapabilities")
                            .path("extensions")
                            .path("io.modelcontextprotocol/tasks")
                            .isObject());
            assertFalse(meta.has("io.agentscope.durable/execution"));
            String method = request.body().path("method").asText();
            assertEquals(method, headers.getFirst("Mcp-Method"));
            if (method.startsWith("tasks/")) {
                assertEquals(id, headers.getFirst("Mcp-Name"));
                assertEquals(id, params.path("taskId").asText());
            } else if (method.equals("tools/call")) {
                assertEquals("report", headers.getFirst("Mcp-Name"));
                assertEquals("report", params.path("name").asText());
                assertEquals("west", headers.getFirst("Mcp-Param-Region"));
                assertEquals("west", params.at("/arguments/region").asText());
            } else assertNull(headers.getFirst("Mcp-Name"));
        }
        assertEquals(responses, requests.get(4).body().at("/params/inputResponses"));
    }

    @Test
    void paginatedDiscoveryAndOrdinaryToolFailureArePreserved() {
        var binding = bind();
        replies.addAll(
                List.of(
                        DISCOVER,
                        "{\"resultType\":\"complete\",\"tools\":[],\"nextCursor\":\"next\"}",
                        LIST,
                        "{\"resultType\":\"complete\",\"content\":[],\"isError\":true,\"structuredContent\":{\"reason\":\"no"
                            + " data\"}}"));
        var direct =
                assertInstanceOf(
                        McpTaskResult.Immediate.class,
                        client.call(binding, request(binding)).block());
        assertTrue(direct.result().isError());
        assertEquals(Map.of("reason", "no data"), direct.result().structuredContent());
        assertEquals("next", requests.get(2).body().at("/params/cursor").asText());
    }

    @Test
    void validatesAndSendsTheSameSnapshotEvenIfTheCallerMutatesItsArguments() {
        var binding = bind();
        var req = request(binding);
        replies.addAll(List.of(DISCOVER, LIST, RECEIPT));
        var call = client.call(binding, req);
        ((ObjectNode) req.call().arguments()).put("region", "changed");
        call.block();
        assertEquals("west", requests.get(2).headers().getFirst("Mcp-Param-Region"));
        assertEquals("west", requests.get(2).body().at("/params/arguments/region").asText());
    }

    @Test
    void invalidHeaderAnnotationsAreRejectedWhenBindingAndUnsafeIntegersStayLocal() {
        replies.addAll(List.of(DISCOVER, LIST.replace("Region", "Bad Name")));
        assertThrows(DurableException.class, () -> client.bind("alias", "v1", "report").block());
        replies.addAll(List.of(DISCOVER, LIST.replace("\"string\"", "\"integer\"")));
        var binding = client.bind("alias", "v1", "report").block();
        requests.clear();
        var args = DurableJson.value(Map.of("region", 9007199254740992L));
        assertThrows(
                DurableException.class,
                () -> client.call(binding, request(binding, "tenant", args)).block());
        assertTrue(requests.isEmpty());
    }

    @Test
    void retryOperatorCannotReissueLostSubmission() {
        var binding = bind();
        replies.addAll(List.of(DISCOVER, LIST, "disconnect", DISCOVER, LIST, RECEIPT));
        var error =
                assertThrows(
                        DurableException.class,
                        () -> client.call(binding, request(binding)).retry(1).block());
        assertEquals(DurableException.Code.CONFLICT, error.code());
        assertEquals(1, methods().stream().filter("tools/call"::equals).count());
    }

    @Test
    void foreignTaskIdInGetResponseIsRejected() {
        var binding = bind();
        replies.add(RECEIPT.replace("\"task\"", "\"complete\""));
        var error =
                assertThrows(DurableException.class, () -> client.get(binding, "remote-2").block());
        assertEquals(DurableException.Code.INCOMPATIBLE, error.code());
        assertFalse(error.getMessage().contains("remote-"));
        assertEquals(List.of("tasks/get"), methods());
    }

    @Test
    void rejectsForeignBindingsAndInvalidArgumentsBeforeNetworkAccess() {
        var binding = bind();
        var request = request(binding);
        assertThrows(
                DurableException.class,
                () -> client.call(binding.route("legacy"), request).block());
        assertThrows(
                DurableException.class,
                () ->
                        client.call(binding, request(binding, "other", request.call().arguments()))
                                .block());
        assertThrows(
                DurableException.class,
                () ->
                        client.call(binding, request(binding, "tenant", DurableJson.parse("{}")))
                                .block());
        assertThrows(
                DurableException.class,
                () -> client(endpoint, "another", TIMEOUT).get(binding, "id").block());
        assertThrows(
                DurableException.class,
                () ->
                        client(endpoint.resolve("/other"), "principal", TIMEOUT)
                                .cancel(binding, "id")
                                .block());
        assertThrows(
                IllegalArgumentException.class,
                () -> client(URI.create("http://user:secret@localhost/mcp"), "principal", TIMEOUT));
        assertThrows(
                DurableException.class,
                () -> client.update(binding, "id", DurableJson.parse("{}")).block());
        assertThrows(DurableException.class, () -> client.get(binding, "bad\r\nid").block());
        assertTrue(requests.isEmpty());
    }

    @Test
    void refusesUnsupportedVersionOrCapabilitiesBeforeDispatch() {
        var binding = bind();
        for (var invalid :
                List.of(
                        DISCOVER.replace("2026-07-28", "2025-11-25"),
                        DISCOVER.replace("io.modelcontextprotocol/tasks", "other"),
                        DISCOVER.replace("\"tools\"", "\"resources\""))) {
            replies.add(invalid);
            assertThrows(
                    DurableException.class, () -> client.call(binding, request(binding)).block());
        }
        assertEquals(List.of("server/discover", "server/discover", "server/discover"), methods());
    }

    @Test
    void descriptorDriftAndAmbiguousNamesBlockDispatchButNotControl() {
        var binding = bind();
        replies.addAll(
                List.of(
                        DISCOVER,
                        LIST.replace("false", "true"),
                        DISCOVER,
                        LIST.replace("\"tools\":[", "\"nextCursor\":\"next\",\"tools\":["),
                        LIST,
                        ACK));
        for (int i = 0; i < 2; i++)
            assertThrows(
                    DurableException.class, () -> client.call(binding, request(binding)).block());
        client.cancel(binding, "remote-1").block();
        assertFalse(methods().contains("tools/call"));
        assertTrue(replies.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "wrong-id",
                "disconnect",
                "unauthorized",
                "redirect",
                "missing-capability",
                "stall"
            })
    void neverReplaysAnUncertainCallOrExposesTheRawError(String mode) {
        var binding = bind();
        replies.addAll(List.of(DISCOVER, LIST, mode));
        var sender =
                mode.equals("stall")
                        ? client(endpoint, "principal", Duration.ofMillis(500))
                        : client;
        var error =
                assertThrows(
                        DurableException.class,
                        () -> sender.call(binding, request(binding)).block());
        assertEquals(List.of("server/discover", "tools/list", "tools/call"), methods());
        assertFalse(error.getMessage().contains("private-server-data"));
        assertNull(error.getCause());
        if (mode.equals("wrong-id") || mode.equals("missing-capability"))
            assertEquals(DurableException.Code.INCOMPATIBLE, error.code());
    }
}
