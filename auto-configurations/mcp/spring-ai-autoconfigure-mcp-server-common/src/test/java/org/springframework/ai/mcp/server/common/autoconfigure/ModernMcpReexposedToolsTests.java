/*
 * Copyright 2023-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.springframework.ai.mcp.server.common.autoconfigure;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.modern.JsonRpc.JSONRPCMessage;
import io.modelcontextprotocol.modern.JsonRpc.JSONRPCRequest;
import io.modelcontextprotocol.modern.McpSchema;
import io.modelcontextprotocol.modern.McpSchema.CacheScope;
import io.modelcontextprotocol.modern.McpSchema.CallToolResult;
import io.modelcontextprotocol.modern.McpSchema.Implementation;
import io.modelcontextprotocol.modern.McpSchema.Tool;
import io.modelcontextprotocol.modern.client.McpAsyncClient;
import io.modelcontextprotocol.modern.client.McpClient;
import io.modelcontextprotocol.modern.client.McpSyncClient;
import io.modelcontextprotocol.modern.client.transport.McpClientTransport;
import io.modelcontextprotocol.modern.server.McpRequestContext;
import io.modelcontextprotocol.modern.server.McpServer;
import io.modelcontextprotocol.modern.server.McpSyncResponse;
import io.modelcontextprotocol.modern.server.McpTransportResponse;
import io.modelcontextprotocol.modern.server.feature.McpSyncTool;
import io.modelcontextprotocol.modern.server.feature.McpSyncToolRepository;
import io.modelcontextprotocol.modern.server.feature.ToolsFeature;
import io.modelcontextprotocol.modern.server.feature.ToolsPage;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import reactor.core.publisher.Flux;

import org.springframework.ai.mcp.AsyncMcpToolCallbackProvider;
import org.springframework.ai.mcp.SyncMcpToolCallbackProvider;
import org.springframework.ai.mcp.modern.client.AsyncModernMcpConnection;
import org.springframework.ai.mcp.modern.client.AsyncModernMcpToolCallbackProvider;
import org.springframework.ai.mcp.modern.client.McpModernConnectionInfo;
import org.springframework.ai.mcp.modern.client.SyncModernMcpConnection;
import org.springframework.ai.mcp.modern.client.SyncModernMcpToolCallbackProvider;
import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class ModernMcpReexposedToolsTests {

	private final ThreadLocal<String> caller = ThreadLocal.withInitial(() -> "application");

	private final List<String> downstreamCallers = new CopyOnWriteArrayList<>();

	private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
		.withPropertyValues("spring.ai.mcp.server.protocol=MODERN", "spring.ai.mcp.server.expose-mcp-client-tools=true",
				"spring.ai.mcp.server.modern.list-ttl=1h", "spring.ai.mcp.server.modern.list-cache-scope=PUBLIC")
		.withConfiguration(AutoConfigurations.of(McpServerJsonMapperAutoConfiguration.class,
				ModernToolCallbackConverterAutoConfiguration.class, McpServerModernAutoConfiguration.class));

	@ParameterizedTest
	@CsvSource({ "SYNC,SYNC,false", "SYNC,ASYNC,false", "ASYNC,SYNC,false", "ASYNC,ASYNC,false", "SYNC,SYNC,true",
			"SYNC,ASYNC,true", "ASYNC,SYNC,true", "ASYNC,ASYNC,true" })
	void resolvesToolsForEachCallerWithoutListingThemAtStartup(String serverType, String clientType, boolean scoped) {
		ToolCallbackProvider provider = provider(clientType, scoped);
		try {
			this.contextRunner.withPropertyValues("spring.ai.mcp.server.type=" + serverType)
				.withBean("downstreamTools", ToolCallbackProvider.class, () -> provider)
				.run(context -> {
					assertThat(context).hasNotFailed();
					assertThat(this.downstreamCallers).isEmpty();
					McpServer gateway = context.getBean(McpServer.class);

					this.caller.set("admin");
					Map<String, Object> adminTools = result(gateway, McpSchema.METHOD_TOOLS_LIST, params());
					assertThat(toolNames(adminTools)).containsExactly("tickets_admin_stats", "tickets_whoami");
					assertThat(adminTools.get("ttlMs")).isEqualTo(0L);
					assertThat(adminTools.get("cacheScope")).isEqualTo("private");
					assertCaller(gateway, "admin");

					this.caller.set("member");
					assertThat(toolNames(result(gateway, McpSchema.METHOD_TOOLS_LIST, params())))
						.containsExactly("tickets_whoami");
					assertCaller(gateway, "member");
					McpTransportResponse denied = gateway
						.handleBlocking(McpTransportContext.EMPTY,
								new JSONRPCRequest(McpSchema.METHOD_TOOLS_CALL, 1,
										params("name", "tickets_admin_stats")))
						.block();
					assertThat(denied).isInstanceOf(McpTransportResponse.Error.class);
					assertThat(((McpTransportResponse.Error) denied).response().error().code())
						.isEqualTo(McpSchema.ErrorCodes.INVALID_PARAMS);
					ExecutorService executor = Executors.newFixedThreadPool(2);
					try {
						CompletableFuture
							.allOf(IntStream.range(0, 20).mapToObj(index -> CompletableFuture.runAsync(() -> {
								String current = index % 2 == 0 ? "admin" : "member";
								this.caller.set(current);
								try {
									assertThat(toolNames(result(gateway, McpSchema.METHOD_TOOLS_LIST, params())))
										.contains("tickets_whoami")
										.hasSize("admin".equals(current) ? 2 : 1);
									assertCaller(gateway, current);
								}
								finally {
									this.caller.remove();
								}
							}, executor)).toArray(CompletableFuture[]::new))
							.join();
					}
					finally {
						executor.shutdownNow();
					}
					assertThat(this.downstreamCallers).doesNotContain("application");
				});
		}
		finally {
			this.caller.remove();
		}
	}

	private ToolCallbackProvider provider(String clientType, boolean scoped) {
		McpServer downstream = McpServer.builder()
			.serverInfo(Implementation.builder("downstream", "1").build())
			.feature(ToolsFeature.ofSync(new CallerToolRepository()))
			.build();
		McpClientTransport transport = request -> request.withRoundTimeout(Flux.deferContextual(context -> {
			McpTransportContext callerContext = context.getOrDefault(McpTransportContext.KEY,
					McpTransportContext.EMPTY);
			return downstream.handle(callerContext, (JSONRPCRequest) request.message())
				.map(ModernMcpReexposedToolsTests::responseMessage)
				.flux();
		}));
		McpModernConnectionInfo info = new McpModernConnectionInfo("tickets",
				Implementation.builder("gateway", "1").build());
		if ("SYNC".equals(clientType)) {
			Supplier<McpSyncClient> factory = () -> {
				McpTransportContext callerContext = callerContext();
				return McpClient.sync(transport).transportContextProvider(() -> callerContext).build();
			};
			Map<String, McpSyncClient> clients = new ConcurrentHashMap<>();
			SyncModernMcpConnection connection = scoped
					? SyncModernMcpConnection
						.scoped(info, factory,
								(connectionInfo, clientFactory) -> clients.computeIfAbsent(this.caller.get(),
										key -> clientFactory.get()))
					: SyncModernMcpConnection.perRequest(info, factory);
			SyncModernMcpToolCallbackProvider modern = SyncModernMcpToolCallbackProvider.builder()
				.connection(connection)
				.build();
			return SyncMcpToolCallbackProvider.builder().modernToolCallbackProvider(modern).build();
		}
		Supplier<McpAsyncClient> factory = () -> McpClient.async(transport).build();
		Map<String, McpAsyncClient> clients = new ConcurrentHashMap<>();
		AsyncModernMcpConnection connection = scoped
				? AsyncModernMcpConnection.scoped(info, factory, (connectionInfo, clientFactory) -> clients
					.computeIfAbsent(this.caller.get(), key -> clientFactory.get()))
				: AsyncModernMcpConnection.perRequest(info, factory);
		AsyncModernMcpToolCallbackProvider modern = AsyncModernMcpToolCallbackProvider.builder()
			.connection(connection.withTransportContext(connectionInfo -> callerContext()))
			.build();
		return AsyncMcpToolCallbackProvider.builder().modernToolCallbackProvider(modern).build();
	}

	@SuppressWarnings("unchecked")
	private static void assertCaller(McpServer gateway, String caller) {
		Map<String, Object> response = result(gateway, McpSchema.METHOD_TOOLS_CALL, params("name", "tickets_whoami"));
		assertThat(response).containsEntry("isError", false);
		assertThat((List<Map<String, Object>>) response.get("content")).singleElement()
			.satisfies(content -> assertThat((String) content.get("text")).contains("\"caller\":\"" + caller + "\""));
	}

	private McpTransportContext callerContext() {
		return McpTransportContext.create(Map.of("caller", this.caller.get()));
	}

	private static JSONRPCMessage responseMessage(McpTransportResponse response) {
		if (response instanceof McpTransportResponse.Result result) {
			return result.response();
		}
		return ((McpTransportResponse.Error) response).response();
	}

	@SuppressWarnings("unchecked")
	private static Map<String, Object> result(McpServer server, String method, Map<String, Object> params) {
		McpTransportResponse response = server
			.handleBlocking(McpTransportContext.EMPTY, new JSONRPCRequest(method, 1, params))
			.block();
		assertThat(response).isInstanceOf(McpTransportResponse.Result.class);
		return (Map<String, Object>) ((McpTransportResponse.Result) response).response().result();
	}

	@SuppressWarnings("unchecked")
	private static List<String> toolNames(Map<String, Object> result) {
		return ((List<Map<String, Object>>) result.get("tools")).stream()
			.map(tool -> (String) tool.get("name"))
			.toList();
	}

	private static Map<String, Object> params(Object... entries) {
		Map<String, Object> params = new HashMap<>();
		params.put("_meta", Map.of(McpSchema.MetaKeys.PROTOCOL_VERSION, McpSchema.LATEST_PROTOCOL_VERSION,
				McpSchema.MetaKeys.CLIENT_CAPABILITIES, Map.of()));
		for (int i = 0; i < entries.length; i += 2) {
			params.put((String) entries[i], entries[i + 1]);
		}
		return params;
	}

	private final class CallerToolRepository implements McpSyncToolRepository {

		@Override
		public ToolsPage list(McpRequestContext context, String cursor) {
			downstreamCallers.add((String) context.transportContext().get("caller"));
			List<Tool> tools = new ArrayList<>();
			tools.add(tool("whoami").definition());
			if ("admin".equals(context.transportContext().get("caller"))) {
				tools.add(tool("admin_stats").definition());
			}
			return new ToolsPage(tools, null, 0L, CacheScope.PRIVATE);
		}

		@Override
		public McpSyncTool find(McpRequestContext context, String name) {
			if ("whoami".equals(name)
					|| ("admin_stats".equals(name) && "admin".equals(context.transportContext().get("caller")))) {
				return tool(name);
			}
			return null;
		}

		private McpSyncTool tool(String name) {
			return McpSyncTool.of(Tool.builder(name, Map.of("type", "object", "properties", Map.of())).build(),
					(context, request) -> {
						downstreamCallers.add((String) context.transportContext().get("caller"));
						return McpSyncResponse.result(CallToolResult.builder()
							.structuredContent(Map.of("caller", context.transportContext().get("caller")))
							.build());
					});
		}

	}

}
