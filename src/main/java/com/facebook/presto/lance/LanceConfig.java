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

import com.facebook.airlift.configuration.Config;
import com.facebook.airlift.configuration.ConfigDescription;

import javax.validation.constraints.NotNull;

public class LanceConfig
{
    private String impl = "dir";

    @NotNull
    public String getImpl()
    {
        return impl;
    }

    @Config("lance.impl")
    @ConfigDescription("Namespace implementation: 'dir', 'rest', or full class name")
    public LanceConfig setImpl(String impl)
    {
        this.impl = impl;
        return this;
    }

    // ===== Namespace Configuration =====

    private boolean singleLevelNs;
    private String parent;

    public boolean isSingleLevelNs()
    {
        return singleLevelNs;
    }

    @Config("lance.single_level_ns")
    @ConfigDescription("Access 1st level namespace with virtual 'default' schema")
    public LanceConfig setSingleLevelNs(boolean singleLevelNs)
    {
        this.singleLevelNs = singleLevelNs;
        return this;
    }

    public String getParent()
    {
        return parent;
    }

    @Config("lance.parent")
    @ConfigDescription("Parent namespace prefix for 3+ level namespaces (use $ as delimiter)")
    public LanceConfig setParent(String parent)
    {
        this.parent = parent;
        return this;
    }

    // ===== Read Configuration =====

    private int readBatchSize = 8192;

    public int getReadBatchSize()
    {
        return readBatchSize;
    }

    @Config("lance.read_batch_size")
    @ConfigDescription("Number of rows per batch during vectorized reads")
    public LanceConfig setReadBatchSize(int readBatchSize)
    {
        this.readBatchSize = readBatchSize;
        return this;
    }

    // ===== Write Configuration =====

    private int maxRowsPerFile = 1_000_000;
    private int maxRowsPerGroup = 100_000;
    private int writeBatchSize = 10_000;

    public int getMaxRowsPerFile()
    {
        return maxRowsPerFile;
    }

    @Config("lance.max_rows_per_file")
    @ConfigDescription("Maximum number of rows per Lance file")
    public LanceConfig setMaxRowsPerFile(int maxRowsPerFile)
    {
        this.maxRowsPerFile = maxRowsPerFile;
        return this;
    }

    public int getMaxRowsPerGroup()
    {
        return maxRowsPerGroup;
    }

    @Config("lance.max_rows_per_group")
    @ConfigDescription("Maximum number of rows per row group within a Lance file")
    public LanceConfig setMaxRowsPerGroup(int maxRowsPerGroup)
    {
        this.maxRowsPerGroup = maxRowsPerGroup;
        return this;
    }

    public int getWriteBatchSize()
    {
        return writeBatchSize;
    }

    @Config("lance.write_batch_size")
    @ConfigDescription("Number of rows to batch before writing to Arrow")
    public LanceConfig setWriteBatchSize(int writeBatchSize)
    {
        this.writeBatchSize = writeBatchSize;
        return this;
    }

    // ===== Cache Configuration =====

    private int cacheSessionMaxEntries = 100;
    private int cacheSessionTtlMinutes = 60;
    private Long cacheSessionIndexCacheSizeBytes;
    private Long cacheSessionMetadataCacheSizeBytes;
    private int cacheDatasetMaxEntries = 100;
    private int cacheDatasetTtlMinutes = 30;

    public int getCacheSessionMaxEntries()
    {
        return cacheSessionMaxEntries;
    }

    @Config("lance.cache.session.max_entries")
    @ConfigDescription("Maximum number of cached sessions")
    public LanceConfig setCacheSessionMaxEntries(int cacheSessionMaxEntries)
    {
        this.cacheSessionMaxEntries = cacheSessionMaxEntries;
        return this;
    }

    public int getCacheSessionTtlMinutes()
    {
        return cacheSessionTtlMinutes;
    }

    @Config("lance.cache.session.ttl_minutes")
    @ConfigDescription("Session cache TTL in minutes")
    public LanceConfig setCacheSessionTtlMinutes(int cacheSessionTtlMinutes)
    {
        this.cacheSessionTtlMinutes = cacheSessionTtlMinutes;
        return this;
    }

    public Long getCacheSessionIndexCacheSizeBytes()
    {
        return cacheSessionIndexCacheSizeBytes;
    }

    @Config("lance.cache.session.index_cache_size_bytes")
    @ConfigDescription("Lance session index cache size in bytes")
    public LanceConfig setCacheSessionIndexCacheSizeBytes(Long cacheSessionIndexCacheSizeBytes)
    {
        this.cacheSessionIndexCacheSizeBytes = cacheSessionIndexCacheSizeBytes;
        return this;
    }

    public Long getCacheSessionMetadataCacheSizeBytes()
    {
        return cacheSessionMetadataCacheSizeBytes;
    }

    @Config("lance.cache.session.metadata_cache_size_bytes")
    @ConfigDescription("Lance session metadata cache size in bytes")
    public LanceConfig setCacheSessionMetadataCacheSizeBytes(Long cacheSessionMetadataCacheSizeBytes)
    {
        this.cacheSessionMetadataCacheSizeBytes = cacheSessionMetadataCacheSizeBytes;
        return this;
    }

    public int getCacheDatasetMaxEntries()
    {
        return cacheDatasetMaxEntries;
    }

    @Config("lance.cache.dataset.max_entries")
    @ConfigDescription("Maximum number of cached datasets")
    public LanceConfig setCacheDatasetMaxEntries(int cacheDatasetMaxEntries)
    {
        this.cacheDatasetMaxEntries = cacheDatasetMaxEntries;
        return this;
    }

    public int getCacheDatasetTtlMinutes()
    {
        return cacheDatasetTtlMinutes;
    }

    @Config("lance.cache.dataset.ttl_minutes")
    @ConfigDescription("Dataset cache TTL in minutes")
    public LanceConfig setCacheDatasetTtlMinutes(int cacheDatasetTtlMinutes)
    {
        this.cacheDatasetTtlMinutes = cacheDatasetTtlMinutes;
        return this;
    }
}
