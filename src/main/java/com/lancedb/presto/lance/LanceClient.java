/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.lancedb.presto.lance;

import com.facebook.airlift.log.Logger;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.spi.ColumnMetadata;
import com.google.common.collect.ImmutableList;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.ReadOptions;
import org.lance.Session;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;

import javax.annotation.PreDestroy;
import javax.inject.Inject;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Central client for accessing Lance datasets through the Lance namespace abstraction.
 *
 * <p>Supports two namespace implementations:
 * <ul>
 *   <li>{@code dir} - DirectoryNamespace: reads Lance datasets from a local or object-store path</li>
 *   <li>{@code rest} - RestNamespace: connects to a Lance REST server</li>
 * </ul>
 */
public class LanceClient
        implements Closeable
{
    private static final Logger log = Logger.get(LanceClient.class);

    public static final String DEFAULT_SCHEMA = "default";
    public static final String TABLE_PATH_SUFFIX = ".lance";

    private final LanceConfig config;
    private final Map<String, String> catalogProperties;
    private final BufferAllocator allocator;
    private final LanceNamespace namespace;
    private final boolean singleLevelNs;
    private final Optional<List<String>> parentPrefix;

    @Inject
    public LanceClient(LanceConfig config, LanceCatalogProperties catalogProperties)
    {
        this.config = requireNonNull(config, "config is null");
        requireNonNull(catalogProperties, "catalogProperties is null");
        this.catalogProperties = catalogProperties.getProperties();

        this.allocator = new RootAllocator(Long.MAX_VALUE);
        this.singleLevelNs = config.isSingleLevelNamespace();

        // Parse parent prefix if present (used for multi-level namespaces)
        String parentProp = this.catalogProperties.get("lance.parent");
        if (parentProp != null && !parentProp.isEmpty()) {
            this.parentPrefix = Optional.of(List.of(parentProp.split("\\$")));
        }
        else {
            this.parentPrefix = Optional.empty();
        }

        // Initialize namespace
        this.namespace = buildNamespace(config.getImpl(), this.catalogProperties);
    }

    private LanceNamespace buildNamespace(String impl, Map<String, String> properties)
    {
        Map<String, String> namespaceProps = new HashMap<>();
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("lance.")) {
                namespaceProps.put(key.substring(6), entry.getValue());
            }
        }
        return LanceNamespace.connect(impl, namespaceProps, allocator);
    }

    /**
     * Lists all schema names available in the configured namespace.
     */
    public List<String> listSchemaNames()
    {
        if (singleLevelNs) {
            return ImmutableList.of(DEFAULT_SCHEMA);
        }

        try {
            ListNamespacesRequest request = new ListNamespacesRequest();
            parentPrefix.ifPresent(prefix -> request.id(prefix));
            ListNamespacesResponse response = namespace.listNamespaces(request);
            Set<String> namespaces = response.getNamespaces();
            if (namespaces == null || namespaces.isEmpty()) {
                return ImmutableList.of();
            }
            return ImmutableList.copyOf(namespaces);
        }
        catch (Exception e) {
            log.warn(e, "Failed to list namespaces");
            return ImmutableList.of();
        }
    }

    /**
     * Lists all table names within a given schema.
     */
    public List<String> listTableNames(String schemaName)
    {
        try {
            List<String> namespaceId = schemaToNamespaceId(schemaName);
            ListTablesRequest request = new ListTablesRequest();
            if (!namespaceId.isEmpty()) {
                request.id(namespaceId);
            }
            ListTablesResponse response = namespace.listTables(request);
            Set<String> tables = response.getTables();
            if (tables == null || tables.isEmpty()) {
                return ImmutableList.of();
            }
            return ImmutableList.copyOf(tables);
        }
        catch (Exception e) {
            log.warn(e, "Failed to list tables in schema %s", schemaName);
            return ImmutableList.of();
        }
    }

    /**
     * Opens a Lance dataset and returns its Arrow schema.
     */
    public Optional<Schema> getTableSchema(String schemaName, String tableName)
    {
        String datasetUri = resolveDatasetUri(schemaName, tableName);
        if (datasetUri == null) {
            return Optional.empty();
        }
        try (Dataset dataset = Dataset.open(allocator, datasetUri, new ReadOptions.Builder().build())) {
            return Optional.of(dataset.getSchema());
        }
        catch (Exception e) {
            log.warn(e, "Failed to get schema for table %s.%s", schemaName, tableName);
            return Optional.empty();
        }
    }

    /**
     * Returns all fragment IDs for the given dataset, used for split generation.
     */
    public List<Integer> getFragmentIds(String datasetUri, Map<String, String> storageOptions)
    {
        if (datasetUri == null) {
            return ImmutableList.of();
        }
        try {
            ReadOptions readOptions = new ReadOptions.Builder()
                    .setStorageOptions(storageOptions)
                    .build();
            try (Dataset dataset = Dataset.open(allocator, datasetUri, readOptions)) {
                return dataset.getFragments().stream()
                        .map(Fragment::getId)
                        .collect(toImmutableList());
            }
        }
        catch (Exception e) {
            log.warn(e, "Failed to get fragments for dataset %s", datasetUri);
            return ImmutableList.of();
        }
    }

    /**
     * Resolves the URI for a Lance dataset.
     */
    public String resolveDatasetUri(String schemaName, String tableName)
    {
        try {
            List<String> tableId = tableToId(schemaName, tableName);
            DescribeTableRequest request = new DescribeTableRequest();
            request.id(tableId);
            DescribeTableResponse response = namespace.describeTable(request);
            if (response == null) {
                return null;
            }
            // Prefer tableUri, then location
            if (response.getTableUri() != null) {
                return response.getTableUri();
            }
            if (response.getLocation() != null) {
                return response.getLocation();
            }
            // Construct from lance.root config
            String root = catalogProperties.get("lance.root");
            if (root != null) {
                if (!singleLevelNs) {
                    return root + "/" + schemaName + "/" + tableName + TABLE_PATH_SUFFIX;
                }
                return root + "/" + tableName + TABLE_PATH_SUFFIX;
            }
            return null;
        }
        catch (Exception e) {
            log.warn(e, "Failed to resolve URI for table %s.%s", schemaName, tableName);
            return null;
        }
    }

    /**
     * Returns the storage options for a given table.
     */
    public Map<String, String> getStorageOptions(String schemaName, String tableName)
    {
        try {
            List<String> tableId = tableToId(schemaName, tableName);
            DescribeTableRequest request = new DescribeTableRequest();
            request.id(tableId);
            DescribeTableResponse response = namespace.describeTable(request);
            if (response == null) {
                return Collections.emptyMap();
            }
            Map<String, String> opts = response.getStorageOptions();
            return opts != null ? opts : Collections.emptyMap();
        }
        catch (Exception e) {
            log.warn(e, "Failed to get storage options for table %s.%s", schemaName, tableName);
            return Collections.emptyMap();
        }
    }

    public BufferAllocator getAllocator()
    {
        return allocator;
    }

    public LanceNamespace getNamespace()
    {
        return namespace;
    }

    // ===== Internal helpers =====

    private List<String> schemaToNamespaceId(String schemaName)
    {
        if (singleLevelNs || DEFAULT_SCHEMA.equals(schemaName)) {
            return parentPrefix.orElse(ImmutableList.of());
        }
        if (parentPrefix.isPresent()) {
            return ImmutableList.<String>builder()
                    .addAll(parentPrefix.get())
                    .add(schemaName)
                    .build();
        }
        return ImmutableList.of(schemaName);
    }

    private List<String> tableToId(String schemaName, String tableName)
    {
        List<String> nsId = schemaToNamespaceId(schemaName);
        return ImmutableList.<String>builder()
                .addAll(nsId)
                .add(tableName)
                .build();
    }

    @Override
    @PreDestroy
    public void close()
    {
        try {
            if (namespace instanceof Closeable) {
                ((Closeable) namespace).close();
            }
        }
        catch (IOException e) {
            log.warn(e, "Error closing Lance namespace");
        }
        finally {
            allocator.close();
        }
    }
}
