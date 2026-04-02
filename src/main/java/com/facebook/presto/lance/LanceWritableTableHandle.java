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

import com.facebook.presto.spi.ConnectorInsertTableHandle;
import com.facebook.presto.spi.ConnectorOutputTableHandle;
import com.facebook.presto.spi.SchemaTableName;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

public class LanceWritableTableHandle
        implements ConnectorInsertTableHandle, ConnectorOutputTableHandle
{
    private final SchemaTableName tableName;
    private final String tablePath;
    private final String schemaJson;
    private final List<LanceColumnHandle> inputColumns;
    private final List<String> tableId;
    private final Map<String, String> storageOptions;
    private final boolean forCreateTable;
    private final String transactionId;

    @JsonCreator
    public LanceWritableTableHandle(
            @JsonProperty("tableName") SchemaTableName tableName,
            @JsonProperty("tablePath") String tablePath,
            @JsonProperty("schemaJson") String schemaJson,
            @JsonProperty("inputColumns") List<LanceColumnHandle> inputColumns,
            @JsonProperty("tableId") List<String> tableId,
            @JsonProperty("storageOptions") Map<String, String> storageOptions,
            @JsonProperty("forCreateTable") boolean forCreateTable,
            @JsonProperty("transactionId") String transactionId)
    {
        this.tableName = requireNonNull(tableName, "tableName is null");
        this.tablePath = requireNonNull(tablePath, "tablePath is null");
        this.schemaJson = requireNonNull(schemaJson, "schemaJson is null");
        this.inputColumns = requireNonNull(inputColumns, "inputColumns is null");
        this.tableId = requireNonNull(tableId, "tableId is null");
        this.storageOptions = requireNonNull(storageOptions, "storageOptions is null");
        this.forCreateTable = forCreateTable;
        this.transactionId = transactionId;
    }

    @JsonProperty
    public SchemaTableName getTableName()
    {
        return tableName;
    }

    @JsonProperty
    public String getTablePath()
    {
        return tablePath;
    }

    @JsonProperty
    public String getSchemaJson()
    {
        return schemaJson;
    }

    @JsonProperty
    public List<LanceColumnHandle> getInputColumns()
    {
        return inputColumns;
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

    @JsonProperty
    public boolean isForCreateTable()
    {
        return forCreateTable;
    }

    @JsonProperty
    public String getTransactionId()
    {
        return transactionId;
    }
}
