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
package com.facebook.presto.lance;

import com.facebook.airlift.log.Logger;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.ManifestSummary;
import org.lance.ReadOptions;
import org.lance.Session;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.namespace.LanceNamespace;
import org.lance.schema.LanceField;
import org.lance.schema.LanceSchema;

import javax.annotation.PreDestroy;
import javax.inject.Inject;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.google.common.collect.ImmutableList.toImmutableList;

public class LanceRuntime
        implements Closeable
{
    private static final Logger log = Logger.get(LanceRuntime.class);

    public static final String DEFAULT_SCHEMA = "default";
    public static final String TABLE_PATH_SUFFIX = ".lance";

    private static final String ANONYMOUS_USER = "__anonymous__";

    private final BufferAllocator allocator;
    private final LanceNamespace namespace;
    private final String root;
    private final boolean singleLevelNs;
    private final Optional<List<String>> parentPrefix;
    private final Map<String, String> namespaceStorageOptions;

    private final Cache<String, Session> sessionCache;
    private final Cache<DatasetCacheKey, Dataset> datasetCache;
    private final Long sessionIndexCacheSizeBytes;
    private final Long sessionMetadataCacheSizeBytes;

    @Inject
    public LanceRuntime(LanceConfig config, @LanceNamespaceProperties Map<String, String> namespaceProperties)
    {
        this.allocator = new RootAllocator(
                RootAllocator.configBuilder()
                        .from(RootAllocator.defaultConfig())
                        .maxAllocation(Long.MAX_VALUE)
                        .build());

        String impl = config.getImpl();
        Map<String, String> properties = new HashMap<>();
        Map<String, String> storageOpts = new HashMap<>();
        for (Map.Entry<String, String> entry : namespaceProperties.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("lance.")) {
                String strippedKey = key.substring(6);
                properties.put(strippedKey, entry.getValue());
                if (strippedKey.startsWith("storage.")) {
                    storageOpts.put(strippedKey.substring(8), entry.getValue());
                }
            }
        }
        this.namespaceStorageOptions = storageOpts;

        if ("dir".equals(impl)) {
            properties.putIfAbsent("manifest_enabled", "true");
            properties.putIfAbsent("dir_listing_enabled", "true");
        }

        this.namespace = LanceNamespace.connect(impl, properties, allocator);
        this.root = properties.get("root");

        this.singleLevelNs = config.isSingleLevelNs();
        String parent = config.getParent();
        if (parent != null && !parent.isEmpty()) {
            this.parentPrefix = Optional.of(Arrays.asList(parent.split("\\$")));
        }
        else {
            this.parentPrefix = Optional.empty();
        }

        this.sessionIndexCacheSizeBytes = config.getCacheSessionIndexCacheSizeBytes();
        this.sessionMetadataCacheSizeBytes = config.getCacheSessionMetadataCacheSizeBytes();

        this.sessionCache = CacheBuilder.newBuilder()
                .maximumSize(config.getCacheSessionMaxEntries())
                .expireAfterAccess(config.getCacheSessionTtlMinutes(), TimeUnit.MINUTES)
                .removalListener((RemovalListener<String, Session>) notification -> {
                    Session session = notification.getValue();
                    if (session != null && !session.isClosed()) {
                        session.close();
                    }
                })
                .build();

        this.datasetCache = CacheBuilder.newBuilder()
                .maximumSize(config.getCacheDatasetMaxEntries())
                .expireAfterAccess(config.getCacheDatasetTtlMinutes(), TimeUnit.MINUTES)
                .removalListener((RemovalListener<DatasetCacheKey, Dataset>) notification -> {
                    Dataset dataset = notification.getValue();
                    if (dataset != null) {
                        try { dataset.close(); }
                        catch (Exception e) { log.warn(e, "Failed to close cached dataset"); }
                    }
                })
                .build();

        log.info("LanceRuntime initialized: impl=%s, root=%s, singleLevelNs=%s", impl, root, singleLevelNs);
    }

    public BufferAllocator getAllocator()
    {
        return allocator;
    }

    public LanceNamespace getNamespace()
    {
        return namespace;
    }

    public String getRoot()
    {
        return root;
    }

    public boolean isSingleLevelNs()
    {
        return singleLevelNs;
    }

    public Optional<List<String>> getParentPrefix()
    {
        return parentPrefix;
    }

    public Map<String, String> getNamespaceStorageOptions()
    {
        return new HashMap<>(namespaceStorageOptions);
    }

    public List<String> trinoSchemaToLanceNamespace(String schema)
    {
        if (singleLevelNs) {
            return Collections.emptyList();
        }
        List<String> namespaceId = List.of(schema);
        return addParentPrefix(namespaceId);
    }

    public List<String> addParentPrefix(List<String> namespaceId)
    {
        if (parentPrefix.isEmpty()) {
            return namespaceId;
        }
        List<String> result = new ArrayList<>(parentPrefix.get());
        result.addAll(namespaceId);
        return result;
    }

    public List<String> getTableId(String schemaName, String tableName)
    {
        List<String> tableId = new ArrayList<>();
        if (parentPrefix.isPresent()) {
            tableId.addAll(parentPrefix.get());
        }
        if (!singleLevelNs) {
            tableId.add(schemaName);
        }
        tableId.add(tableName);
        return tableId;
    }

    private Session getOrCreateSession(String userIdentity)
    {
        String key = normalizeUserIdentity(userIdentity);
        try {
            return sessionCache.get(key, () -> {
                Session.Builder builder = Session.builder();
                if (sessionIndexCacheSizeBytes != null) {
                    builder.indexCacheSizeBytes(sessionIndexCacheSizeBytes);
                }
                if (sessionMetadataCacheSizeBytes != null) {
                    builder.metadataCacheSizeBytes(sessionMetadataCacheSizeBytes);
                }
                return builder.build();
            });
        }
        catch (ExecutionException e) {
            throw new RuntimeException("Failed to create Lance session", e);
        }
    }

    private static String normalizeUserIdentity(String userIdentity)
    {
        return (userIdentity == null || userIdentity.isEmpty()) ? ANONYMOUS_USER : userIdentity;
    }

    public Dataset getDataset(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        DatasetCacheKey key = new DatasetCacheKey(userIdentity, tablePath, version);
        try {
            return datasetCache.get(key, () -> openDataset(userIdentity, tablePath, version, storageOptions));
        }
        catch (ExecutionException e) {
            throw new RuntimeException("Failed to open dataset: " + tablePath, e);
        }
    }

    public Dataset openDatasetDirect(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        return openDataset(userIdentity, tablePath, version, storageOptions);
    }

    private Dataset openDataset(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Session session = getOrCreateSession(userIdentity);
        ReadOptions.Builder optionsBuilder = new ReadOptions.Builder().setSession(session);
        if (version != null) {
            optionsBuilder.setVersion(version);
        }
        if (storageOptions != null && !storageOptions.isEmpty()) {
            optionsBuilder.setStorageOptions(storageOptions);
        }
        return Dataset.open(allocator, tablePath, optionsBuilder.build());
    }

    public long getLatestVersion(String userIdentity, String tablePath, Map<String, String> storageOptions)
    {
        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            return dataset.version();
        }
    }

    public List<Fragment> getFragments(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getFragments();
    }

    public Schema getSchema(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getSchema();
    }

    public LanceSchema getLanceSchema(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getLanceSchema();
    }

    public Map<String, ColumnHandle> getColumnHandles(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        LanceSchema lanceSchema = getLanceSchema(userIdentity, tablePath, version, storageOptions);
        Map<String, ColumnHandle> result = new LinkedHashMap<>();
        for (LanceField f : lanceSchema.fields()) {
            result.put(f.getName(), new LanceColumnHandle(
                    f.getName(),
                    LanceColumnHandle.toPrestoType(f),
                    f.isNullable(),
                    f.getId()));
        }
        return result;
    }

    public List<LanceColumnHandle> getColumnHandleList(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        LanceSchema lanceSchema = getLanceSchema(userIdentity, tablePath, version, storageOptions);
        List<LanceColumnHandle> result = new ArrayList<>();
        for (LanceField f : lanceSchema.fields()) {
            result.add(new LanceColumnHandle(
                    f.getName(),
                    LanceColumnHandle.toPrestoType(f),
                    f.isNullable(),
                    f.getId()));
        }
        return result;
    }

    public List<ColumnMetadata> getColumnMetadata(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Map<String, ColumnHandle> columnHandles = getColumnHandles(userIdentity, tablePath, version, storageOptions);
        return columnHandles.values().stream()
                .map(c -> ((LanceColumnHandle) c).getColumnMetadata())
                .collect(toImmutableList());
    }

    public ManifestSummary getManifestSummary(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getVersion().getManifestSummary();
    }

    public void invalidate(String userIdentity, String tablePath)
    {
        String normalizedUser = normalizeUserIdentity(userIdentity);
        datasetCache.asMap().keySet().removeIf(key ->
                Objects.equals(key.userIdentity, normalizedUser) &&
                        Objects.equals(key.tablePath, tablePath));
    }

    public LanceScanner openDatasetScanner(String userIdentity, String tablePath, Long version,
            List<Integer> fragmentIds, ScanOptions scanOptions, Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        ScanOptions.Builder scanBuilder = new ScanOptions.Builder(scanOptions)
                .fragmentIds(fragmentIds);
        return dataset.newScan(scanBuilder.build());
    }

    @Override
    @PreDestroy
    public void close()
    {
        datasetCache.asMap().forEach((key, dataset) -> {
            if (dataset != null) {
                try { dataset.close(); }
                catch (Exception e) { log.warn(e, "Failed to close dataset during shutdown"); }
            }
        });
        datasetCache.invalidateAll();

        sessionCache.asMap().forEach((key, session) -> {
            if (session != null && !session.isClosed()) {
                session.close();
            }
        });
        sessionCache.invalidateAll();

        if (namespace instanceof Closeable closeable) {
            try { closeable.close(); }
            catch (Exception e) { log.warn(e, "Failed to close namespace"); }
        }
    }

    private static class DatasetCacheKey
    {
        private final String userIdentity;
        private final String tablePath;
        private final Long version;

        DatasetCacheKey(String userIdentity, String tablePath, Long version)
        {
            this.userIdentity = normalizeUserIdentity(userIdentity);
            this.tablePath = tablePath;
            this.version = version;
        }

        @Override
        public boolean equals(Object o)
        {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            DatasetCacheKey that = (DatasetCacheKey) o;
            return Objects.equals(userIdentity, that.userIdentity) &&
                    Objects.equals(tablePath, that.tablePath) &&
                    Objects.equals(version, that.version);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(userIdentity, tablePath, version);
        }
    }
}
