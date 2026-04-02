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

import com.facebook.airlift.configuration.Config;
import com.facebook.airlift.configuration.ConfigDescription;

import javax.validation.constraints.Min;
import javax.validation.constraints.NotNull;

/**
 * Configuration for the Lance Presto connector.
 *
 * <p>Directory namespace example catalog properties:
 * <pre>
 * connector.name=lance
 * lance.impl=dir
 * lance.root=/path/to/warehouse
 * </pre>
 *
 * <p>REST namespace example catalog properties:
 * <pre>
 * connector.name=lance
 * lance.impl=rest
 * lance.uri=https://api.lancedb.com
 * </pre>
 */
public class LanceConfig
{
    /**
     * Namespace implementation type.
     * Built-in: "dir" for DirectoryNamespace, "rest" for RestNamespace.
     */
    private String impl = "dir";

    /**
     * Whether to use single-level namespace mode (access tables directly with a virtual "default" schema).
     */
    private boolean singleLevelNamespace;

    /**
     * Number of rows per batch during vectorized reads.
     */
    private int readBatchSize = 8192;

    /**
     * Maximum number of rows per Lance file during writes.
     */
    private int maxRowsPerFile = 1_000_000;

    /**
     * Maximum number of rows per row group within a file.
     */
    private int maxRowsPerGroup = 100_000;

    @NotNull
    public String getImpl()
    {
        return impl;
    }

    @Config("lance.impl")
    @ConfigDescription("Namespace implementation: 'dir' for directory-based, 'rest' for REST API")
    public LanceConfig setImpl(String impl)
    {
        this.impl = impl;
        return this;
    }

    public boolean isSingleLevelNamespace()
    {
        return singleLevelNamespace;
    }

    @Config("lance.single_level_namespace")
    @ConfigDescription("Use single-level namespace with virtual 'default' schema")
    public LanceConfig setSingleLevelNamespace(boolean singleLevelNamespace)
    {
        this.singleLevelNamespace = singleLevelNamespace;
        return this;
    }

    @Min(1)
    public int getReadBatchSize()
    {
        return readBatchSize;
    }

    @Config("lance.read_batch_size")
    @ConfigDescription("Number of rows per batch during vectorized reads (default: 8192)")
    public LanceConfig setReadBatchSize(int readBatchSize)
    {
        this.readBatchSize = readBatchSize;
        return this;
    }

    @Min(1)
    public int getMaxRowsPerFile()
    {
        return maxRowsPerFile;
    }

    @Config("lance.max_rows_per_file")
    @ConfigDescription("Maximum number of rows per Lance file (default: 1,000,000)")
    public LanceConfig setMaxRowsPerFile(int maxRowsPerFile)
    {
        this.maxRowsPerFile = maxRowsPerFile;
        return this;
    }

    @Min(1)
    public int getMaxRowsPerGroup()
    {
        return maxRowsPerGroup;
    }

    @Config("lance.max_rows_per_group")
    @ConfigDescription("Maximum number of rows per row group within a Lance file (default: 100,000)")
    public LanceConfig setMaxRowsPerGroup(int maxRowsPerGroup)
    {
        this.maxRowsPerGroup = maxRowsPerGroup;
        return this;
    }
}
