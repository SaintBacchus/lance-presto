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

import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.SchemaTableName;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

public class LanceTableHandle
        implements ConnectorTableHandle
{
    private final String schemaName;
    private final String tableName;
    private final String tablePath;
    private final List<String> tableId;
    private final Map<String, String> storageOptions;
    private final OptionalLong limit;
    private final Long datasetVersion;

    public LanceTableHandle(
            String schemaName,
            String tableName,
            String tablePath,
            List<String> tableId,
            Map<String, String> storageOptions,
            Long datasetVersion)
    {
        this(schemaName, tableName, tablePath, tableId, storageOptions, OptionalLong.empty(), datasetVersion);
    }

    @JsonCreator
    public LanceTableHandle(
            @JsonProperty("schemaName") String schemaName,
            @JsonProperty("tableName") String tableName,
            @JsonProperty("tablePath") String tablePath,
            @JsonProperty("tableId") List<String> tableId,
            @JsonProperty("storageOptions") Map<String, String> storageOptions,
            @JsonProperty("limit") Long limit,
            @JsonProperty("datasetVersion") Long datasetVersion)
    {
        this(schemaName, tableName, tablePath, tableId, storageOptions,
                limit != null ? OptionalLong.of(limit) : OptionalLong.empty(),
                datasetVersion);
    }

    public LanceTableHandle(
            String schemaName,
            String tableName,
            String tablePath,
            List<String> tableId,
            Map<String, String> storageOptions,
            OptionalLong limit,
            Long datasetVersion)
    {
        this.schemaName = requireNonNull(schemaName, "schemaName is null");
        this.tableName = requireNonNull(tableName, "tableName is null");
        this.tablePath = requireNonNull(tablePath, "tablePath is null");
        this.tableId = requireNonNull(tableId, "tableId is null");
        this.storageOptions = storageOptions != null ? new HashMap<>(storageOptions) : new HashMap<>();
        this.limit = requireNonNull(limit, "limit is null");
        this.datasetVersion = datasetVersion;
    }

    @JsonProperty
    public String getSchemaName()
    {
        return schemaName;
    }

    @JsonProperty
    public String getTableName()
    {
        return tableName;
    }

    @JsonProperty
    public String getTablePath()
    {
        return tablePath;
    }

    @JsonProperty
    public List<String> getTableId()
    {
        return tableId;
    }

    @JsonProperty
    public Map<String, String> getStorageOptions()
    {
        return storageOptions;
    }

    @JsonIgnore
    public boolean isStorageOptionsExpired()
    {
        String expiresAtStr = storageOptions.get("expires_at_millis");
        if (expiresAtStr == null) {
            return false;
        }
        try {
            long expiresAt = Long.parseLong(expiresAtStr);
            return System.currentTimeMillis() >= (expiresAt - 60_000);
        }
        catch (NumberFormatException e) {
            return false;
        }
    }

    @JsonIgnore
    public OptionalLong getLimit()
    {
        return limit;
    }

    @JsonProperty("limit")
    public Long getLimitForJson()
    {
        return limit.isPresent() ? limit.getAsLong() : null;
    }

    @JsonProperty("datasetVersion")
    public Long getDatasetVersion()
    {
        return datasetVersion;
    }

    @JsonIgnore
    public SchemaTableName getSchemaTableName()
    {
        return new SchemaTableName(schemaName, tableName);
    }

    public LanceTableHandle withStorageOptions(Map<String, String> newStorageOptions)
    {
        return new LanceTableHandle(schemaName, tableName, tablePath, tableId, newStorageOptions, limit, datasetVersion);
    }

    public LanceTableHandle withLimit(long newLimit)
    {
        return new LanceTableHandle(schemaName, tableName, tablePath, tableId, storageOptions, OptionalLong.of(newLimit), datasetVersion);
    }

    public LanceTableHandle withDatasetVersion(Long newDatasetVersion)
    {
        return new LanceTableHandle(schemaName, tableName, tablePath, tableId, storageOptions, limit, newDatasetVersion);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LanceTableHandle that = (LanceTableHandle) o;
        return Objects.equals(tableName, that.tableName) &&
                Objects.equals(tablePath, that.tablePath) &&
                Objects.equals(tableId, that.tableId) &&
                Objects.equals(limit, that.limit) &&
                Objects.equals(datasetVersion, that.datasetVersion);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(tableName, tablePath, tableId, limit, datasetVersion);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("tableName", tableName)
                .add("tablePath", tablePath)
                .add("tableId", tableId)
                .add("limit", limit)
                .toString();
    }
}
