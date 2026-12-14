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
import io.agentscope.core.Version;
import io.agentscope.core.tool.ToolValidator;
import io.agentscope.durable.DurableException;
import io.agentscope.durable.DurableException.Code;
import io.agentscope.durable.DurableJson;
import io.agentscope.durable.DurableTypes.ExecutionRequest;
import io.agentscope.durable.ToolBinding;
import io.modelcontextprotocol.modern.JsonRpc;
import io.modelcontextprotocol.modern.McpSchema;
import io.modelcontextprotocol.modern.ToolParamHeaderAnnotations;
import io.modelcontextprotocol.modern.client.McpClient;
import io.modelcontextprotocol.modern.client.transport.HttpClientMcpTransport;
import io.modelcontextprotocol.modern.client.transport.McpHttpRequestCustomizer;
import io.modelcontextprotocol.modern.client.transport.McpHttpStatusException;
import io.modelcontextprotocol.modern.client.transport.McpTransportRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import reactor.core.publisher.Mono;

/** One stateless MCP Tasks endpoint and authorization scope. No polling or resubmission here. */
final class McpTaskClient {
    static final String VERSION = "2026-07-28";
    private static final String TASKS = "io.modelcontextprotocol/tasks";
    private static final Map<String, Object> META =
            Map.of(
                    "io.modelcontextprotocol/protocolVersion", VERSION,
                    "io.modelcontextprotocol/clientCapabilities",
                            Map.of("extensions", Map.of(TASKS, Map.of())),
                    "io.modelcontextprotocol/clientInfo",
                            Map.of("name", "agentscope-durable-mcp", "version", Version.VERSION));

    private final JsonNode server;
    private final HttpClientMcpTransport transport;
    private final Duration timeout;

    /** The host resolves credentials. Only the stable principal reference enters a binding. */
    McpTaskClient(
            URI endpoint,
            String namespace,
            String principal,
            String authorization,
            Duration timeout) {
        if (endpoint.getHost() == null
                || !Set.of("https", "http").contains(endpoint.getScheme())
                || endpoint.getRawUserInfo() != null
                || endpoint.getRawFragment() != null
                || endpoint.getRawQuery() != null)
            throw new IllegalArgumentException(
                    "Expected an HTTP endpoint without credentials or query");
        if (timeout.isNegative() || timeout.isZero())
            throw new IllegalArgumentException("Expected a positive timeout");
        this.timeout = timeout;
        server =
                DurableJson.value(
                        Map.of(
                                "url", endpoint.toASCIIString(),
                                "namespace", DurableJson.text(namespace, "namespace"),
                                "principal", DurableJson.text(principal, "principal")));
        var builder =
                HttpClientMcpTransport.builder(endpoint)
                        .connectTimeout(timeout)
                        .customizeClient(
                                client -> client.followRedirects(HttpClient.Redirect.NEVER));
        if (authorization != null)
            builder.requestCustomizer(
                    McpHttpRequestCustomizer.fromSync(
                            (request, headers, context) ->
                                    headers.set("Authorization", authorization)));
        transport = builder.build();
    }

    /** Freeze the original descriptor including extension fields and permission hints. */
    Mono<ToolBinding> bind(String alias, String version, String tool) {
        return discover(tool).map(descriptor -> binding(alias, version, descriptor));
    }

    private ToolBinding binding(String alias, String version, JsonNode descriptor) {
        var tool = schemaTool(descriptor);
        annotations(tool);
        var schema = new HashMap<String, Object>();
        schema.put("name", alias);
        schema.put("description", descriptor.path("description").asText(""));
        schema.put("parameters", descriptor.get("inputSchema"));
        if (descriptor.hasNonNull("outputSchema"))
            schema.put("outputSchema", descriptor.get("outputSchema"));
        var target =
                Map.of(
                        "server",
                        server,
                        "tool",
                        tool.name(),
                        "descriptor",
                        descriptor,
                        "taskProtocol",
                        VERSION);
        return new ToolBinding(
                alias, version, "mcp-tasks", DurableJson.value(schema), DurableJson.value(target));
    }

    Mono<McpTaskResult> call(ToolBinding binding, ExecutionRequest request) {
        // Use the same snapshot for validation, mirrored headers and the eventual HTTP body.
        var args = DurableJson.copy(request.call().arguments());
        var submitted = new AtomicBoolean();
        return Mono.defer(
                () -> {
                    binding.verify(request);
                    var target = verify(binding);
                    if (!request.session().namespace().equals(server.path("namespace").asText()))
                        throw incompatible("MCP task namespace differs");
                    var descriptor = target.required("descriptor");
                    var tool = schemaTool(descriptor);
                    var headers = argumentHeaders(tool, args);
                    return discover(tool.name())
                            .flatMap(
                                    live -> {
                                        if (!DurableJson.hash(descriptor)
                                                .equals(DurableJson.hash(live)))
                                            throw incompatible("MCP tool descriptor changed");
                                        // A retry operator must never replay a submitted tools/call
                                        // after a lost reply.
                                        if (!submitted.compareAndSet(false, true))
                                            throw new DurableException(
                                                    Code.CONFLICT,
                                                    "MCP task submission already attempted");
                                        var params =
                                                Map.<String, Object>of(
                                                        "name", tool.name(), "arguments", args);
                                        return rpc("tools/call", tool.name(), params, headers);
                                    })
                            .map(McpTaskResult::parseCall);
                });
    }

    // A changed tools/list must not make an already admitted task unreachable.
    Mono<McpTaskResult.Task> get(ToolBinding binding, String taskId) {
        return control(binding, "tasks/get", taskId, Map.of())
                .map(result -> McpTaskResult.parseGet(result, taskId));
    }

    Mono<Void> cancel(ToolBinding binding, String taskId) {
        return control(binding, "tasks/cancel", taskId, Map.of())
                .doOnNext(McpTaskResult::validateAck)
                .then();
    }

    Mono<Void> update(ToolBinding binding, String taskId, JsonNode inputResponses) {
        if (inputResponses == null || !inputResponses.isObject() || inputResponses.isEmpty())
            return Mono.error(
                    new DurableException(Code.INVALID, "Expected MCP task input responses"));
        return control(
                        binding,
                        "tasks/update",
                        taskId,
                        Map.of("inputResponses", DurableJson.copy(inputResponses)))
                .doOnNext(McpTaskResult::validateAck)
                .then();
    }

    private Mono<JsonNode> control(
            ToolBinding binding, String method, String id, Map<String, Object> extra) {
        return Mono.defer(
                () -> {
                    verify(binding);
                    if (id == null || id.isBlank() || id.chars().anyMatch(Character::isISOControl))
                        throw new DurableException(Code.INVALID, "Invalid MCP task identifier");
                    var params = new HashMap<>(extra);
                    params.put("taskId", id);
                    return rpc(method, id, params, Map.of());
                });
    }

    private JsonNode verify(ToolBinding binding) {
        var target = binding.target();
        if (target.has("kind")
                || !VERSION.equals(target.path("taskProtocol").textValue())
                || !server.equals(target.path("server"))
                || !target.path("tool").isTextual()
                || !target.path("tool").equals(target.path("descriptor").path("name")))
            throw incompatible("MCP task binding differs");
        return target;
    }

    private Mono<JsonNode> discover(String tool) {
        return rpc("server/discover", null, Map.of(), Map.of())
                .flatMap(
                        result -> {
                            var versions = result.path("supportedVersions");
                            var capabilities = result.path("capabilities");
                            boolean supported = false;
                            for (var version : versions)
                                if (VERSION.equals(version.textValue())) supported = true;
                            if (!"complete".equals(result.path("resultType").textValue())
                                    || !versions.isArray()
                                    || !supported
                                    || !capabilities.path("tools").isObject()
                                    || !capabilities.path("extensions").path(TASKS).isObject())
                                throw incompatible("Server does not support MCP Tasks " + VERSION);
                            return find(tool, null, null, McpClient.DEFAULT_MAX_LIST_PAGES);
                        });
    }

    private Mono<JsonNode> find(String name, String cursor, JsonNode previous, int pagesLeft) {
        if (pagesLeft == 0) return Mono.error(incompatible("MCP tool listing exceeded page limit"));
        return rpc(
                        "tools/list",
                        null,
                        cursor == null ? Map.of() : Map.of("cursor", cursor),
                        Map.of())
                .flatMap(
                        page -> {
                            if (!"complete".equals(page.path("resultType").textValue())
                                    || !page.path("tools").isArray())
                                throw incompatible("Invalid MCP tool listing");
                            var match = previous;
                            for (var tool : page.get("tools")) {
                                if (!name.equals(tool.path("name").textValue())) continue;
                                if (match != null || !tool.path("inputSchema").isObject())
                                    throw incompatible("Invalid or ambiguous MCP tool descriptor");
                                match = tool;
                            }
                            if (page.hasNonNull("nextCursor")) {
                                String next = page.get("nextCursor").textValue();
                                if (next == null || next.equals(cursor))
                                    throw incompatible("Invalid MCP tool cursor");
                                return find(name, next, match, pagesLeft - 1);
                            }
                            if (match == null) throw incompatible("MCP tool is unavailable");
                            return Mono.just(match);
                        });
    }

    @SuppressWarnings("unchecked")
    private static McpSchema.Tool schemaTool(JsonNode descriptor) {
        Map<String, Object> schema =
                DurableJson.convert(descriptor.required("inputSchema"), Map.class);
        return McpSchema.Tool.builder(descriptor.required("name").textValue(), schema).build();
    }

    // The raw SDK transport mirrors headers but does not interpret x-mcp-header itself.
    private static ToolParamHeaderAnnotations annotations(McpSchema.Tool tool) {
        var annotations = ToolParamHeaderAnnotations.parse(tool);
        if (!annotations.isValid()) throw incompatible("Invalid MCP parameter header annotations");
        return annotations;
    }

    private static Map<String, String> argumentHeaders(McpSchema.Tool tool, JsonNode args) {
        // Validate the exact JSON on the wire, including explicitly supplied nulls.
        if (!args.isObject() || ToolValidator.validateJsonOutput(args, tool.inputSchema()) != null)
            throw new DurableException(Code.INVALID, "Invalid MCP task arguments");
        var headers = new HashMap<String, String>();
        for (var annotation : annotations(tool).valid()) {
            var value = args;
            for (var key : annotation.path()) value = value.path(key);
            if (!value.isValueNode() || value.isNull()) continue;
            String encoded = value.asText();
            if (annotation.type() == ToolParamHeaderAnnotations.Type.INTEGER && value.isNumber()) {
                if (Math.abs(value.doubleValue()) > 9_007_199_254_740_991L)
                    throw new DurableException(Code.INVALID, "MCP header integer out of range");
                encoded = value.decimalValue().stripTrailingZeros().toPlainString();
            }
            headers.put(annotation.name(), encoded);
        }
        return headers;
    }

    private Mono<JsonNode> rpc(
            String method, String name, Map<String, Object> params, Map<String, String> headers) {
        return Mono.defer(
                        () -> {
                            var body = new HashMap<>(params);
                            body.put("_meta", META);
                            String id = UUID.randomUUID().toString();
                            var rpc = new JsonRpc.JSONRPCRequest(method, id, body);
                            var request =
                                    McpTransportRequest.builder(rpc, VERSION)
                                            .roundTimeout(timeout)
                                            .paramHeaders(headers);
                            if (name != null) request.name(name);
                            return transport
                                    .exchange(request.build())
                                    .ofType(JsonRpc.JSONRPCResponse.class)
                                    .single()
                                    .timeout(timeout)
                                    .map(response -> response(method, id, response));
                        })
                .onErrorMap(
                        e -> !(e instanceof DurableException),
                        e -> {
                            // SDK exceptions may contain the URI, task identifier or remote
                            // response body.
                            String status =
                                    e instanceof McpHttpStatusException http
                                            ? " (HTTP " + http.statusCode() + ")"
                                            : "";
                            return new DurableException(
                                    Code.UNAVAILABLE, "MCP " + method + " unavailable" + status);
                        });
    }

    private static JsonNode response(String method, String id, JsonRpc.JSONRPCResponse response) {
        if (!id.equals(response.id())
                || !"2.0".equals(response.jsonrpc())
                || (response.result() == null) == (response.error() == null))
            throw incompatible("Invalid MCP response envelope");
        if (response.error() != null) {
            Integer code = response.error().code();
            if (Integer.valueOf(-32021).equals(code))
                throw incompatible("Missing required MCP client capability");
            var category = Integer.valueOf(-32602).equals(code) ? Code.INVALID : Code.UNAVAILABLE;
            throw new DurableException(category, "MCP " + method + " error " + code);
        }
        return DurableJson.value(response.result());
    }

    private static DurableException incompatible(String message) {
        return new DurableException(Code.INCOMPATIBLE, message);
    }
}
