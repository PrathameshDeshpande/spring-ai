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

package org.springframework.ai.mcp.modern;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Function;
import java.util.function.Supplier;

import io.modelcontextprotocol.modern.McpSchema.CacheScope;
import io.modelcontextprotocol.modern.McpSchema.Tool;
import io.modelcontextprotocol.modern.server.McpRequestContext;
import io.modelcontextprotocol.modern.server.feature.McpAsyncTool;
import io.modelcontextprotocol.modern.server.feature.McpAsyncToolRepository;
import io.modelcontextprotocol.modern.server.feature.McpChangeBroadcaster;
import io.modelcontextprotocol.modern.server.feature.ServerChange;
import io.modelcontextprotocol.modern.server.feature.ToolsPage;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import org.springframework.util.Assert;

/**
 * The asynchronous twin of {@link InMemorySyncToolRepository}: a
 * {@link McpAsyncToolRepository} that keeps {@link McpAsyncTool}s in a sorted, concurrent
 * map. Tools can be added and removed at runtime; each change is broadcast as
 * {@code notifications/tools/list_changed} when a change broadcaster is configured.
 * Listings are paged by name with an opaque key cursor when a page size is set.
 *
 * @author Christian Tzolov
 * @since 2.1.0
 */
public final class InMemoryAsyncToolRepository implements McpAsyncToolRepository {

	private final Map<String, McpAsyncTool> tools = new ConcurrentSkipListMap<>();

	private final @Nullable McpChangeBroadcaster changeBroadcaster;

	private final @Nullable Integer pageSize;

	private final @Nullable Function<McpRequestContext, List<McpAsyncTool>> toolResolver;

	private InMemoryAsyncToolRepository(Builder builder) {
		Assert.isTrue(builder.pageSize == null || builder.pageSize > 0, "pageSize must be positive");
		this.changeBroadcaster = builder.changeBroadcaster;
		this.pageSize = builder.pageSize;
		this.toolResolver = builder.toolResolver;
		builder.tools.forEach(this::put);
	}

	public static Builder builder() {
		return new Builder();
	}

	/**
	 * Adds a tool and notifies listening clients.
	 * @throws IllegalArgumentException if a tool with the same name exists
	 */
	public void add(McpAsyncTool tool) {
		put(tool);
		broadcastListChanged();
	}

	/**
	 * Removes a tool by name and notifies listening clients.
	 * @return whether a tool was removed
	 */
	public boolean remove(String name) {
		Assert.hasText(name, "name must not be empty");
		boolean removed = this.tools.remove(name) != null;
		if (removed) {
			broadcastListChanged();
		}
		return removed;
	}

	@Override
	public Mono<ToolsPage> list(McpRequestContext ctx, @Nullable String cursor) {
		Supplier<ToolsPage> listing = () -> {
			Pagination.Page<Tool> page = Pagination.page(requestTools(ctx).values(), tool -> tool.definition().name(),
					McpAsyncTool::definition, cursor, this.pageSize);
			return new ToolsPage(page.items(), page.nextCursor(), this.toolResolver != null ? 0L : null,
					this.toolResolver != null ? CacheScope.PRIVATE : null);
		};
		return this.toolResolver == null ? Mono.fromSupplier(listing)
				: McpModernAsyncUtils.fromBlocking(ctx, listing::get);
	}

	@Override
	public Mono<McpAsyncTool> find(McpRequestContext ctx, String name) {
		if (this.toolResolver == null) {
			return Mono.fromSupplier(() -> this.tools.get(name));
		}
		return McpModernAsyncUtils.fromBlocking(ctx, () -> {
			McpAsyncTool local = this.tools.get(name);
			return local != null ? local : requestTools(ctx).get(name);
		});
	}

	private Map<String, McpAsyncTool> requestTools(McpRequestContext ctx) {
		if (this.toolResolver == null) {
			return this.tools;
		}
		Map<String, McpAsyncTool> resolved = new TreeMap<>(this.tools);
		for (McpAsyncTool tool : this.toolResolver.apply(ctx)) {
			resolved.putIfAbsent(tool.definition().name(), tool);
		}
		return resolved;
	}

	private void put(McpAsyncTool tool) {
		Assert.notNull(tool, "tool must not be null");
		String name = tool.definition().name();
		if (this.tools.putIfAbsent(name, tool) != null) {
			throw new IllegalArgumentException("Tool with name '" + name + "' already exists");
		}
	}

	private void broadcastListChanged() {
		if (this.changeBroadcaster != null) {
			this.changeBroadcaster.broadcast(new ServerChange.ToolsListChanged());
		}
	}

	/**
	 * Builder for {@link InMemoryAsyncToolRepository}.
	 */
	public static final class Builder {

		private final List<McpAsyncTool> tools = new ArrayList<>();

		private @Nullable McpChangeBroadcaster changeBroadcaster;

		private @Nullable Integer pageSize;

		private @Nullable Function<McpRequestContext, List<McpAsyncTool>> toolResolver;

		private Builder() {
		}

		public Builder tool(McpAsyncTool tool) {
			Assert.notNull(tool, "tool must not be null");
			this.tools.add(tool);
			return this;
		}

		public Builder tools(List<McpAsyncTool> tools) {
			Assert.notNull(tools, "tools must not be null");
			this.tools.addAll(tools);
			return this;
		}

		/**
		 * Receives {@code tools/list_changed} broadcasts. Unset, changes are not
		 * announced.
		 */
		public Builder changeBroadcaster(@Nullable McpChangeBroadcaster changeBroadcaster) {
			this.changeBroadcaster = changeBroadcaster;
			return this;
		}

		/**
		 * Maximum number of tools per {@code tools/list} page. Unset returns all tools on
		 * one page.
		 */
		public Builder pageSize(@Nullable Integer pageSize) {
			this.pageSize = pageSize;
			return this;
		}

		/**
		 * Resolves additional tools for each listing and lookup, in the current request.
		 * The tools are never kept between requests. Registered tools take precedence
		 * when a resolved tool has the same name. Listings are private and have a zero
		 * TTL, regardless of server defaults.
		 * @param toolResolver the request-specific tool resolver; may block
		 * @return this builder
		 * @since 2.1.1
		 */
		public Builder toolResolver(Function<McpRequestContext, List<McpAsyncTool>> toolResolver) {
			Assert.notNull(toolResolver, "toolResolver must not be null");
			this.toolResolver = toolResolver;
			return this;
		}

		public InMemoryAsyncToolRepository build() {
			return new InMemoryAsyncToolRepository(this);
		}

	}

}
