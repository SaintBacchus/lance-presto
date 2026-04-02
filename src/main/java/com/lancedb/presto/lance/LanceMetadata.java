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

import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.ConnectorTableLayout;
import com.facebook.presto.spi.ConnectorTableLayoutHandle;
import com.facebook.presto.spi.ConnectorTableLayoutResult;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.Constraint;
import com.facebook.presto.spi.SchemaTableName;
import com.facebook.presto.spi.SchemaTablePrefix;
import com.facebook.presto.spi.TableNotFoundException;
import com.facebook.presto.spi.connector.ConnectorMetadata;
import com.facebook.presto.common.type.Type;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import javax.inject.Inject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class LanceMetadata
        implements ConnectorMetadata
{
    private final String connectorId;
    private final LanceClient lanceClient;

    @Inject
    public LanceMetadata(LanceConnectorId connectorId, LanceClient lanceClient)
    {
        this.connectorId = requireNonNull(connectorId, "connectorId is null").toString();
        this.lanceClient = requireNonNull(lanceClient, "lanceClient is null");
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        return lanceClient.listSchemaNames();
    }

    @Override
    public LanceTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName)
    {
        requireNonNull(tableName, "tableName is null");

        List<String> schemas = lanceClient.listSchemaNames();
        if (!schemas.contains(tableName.getSchemaName())) {
            return null;
        }

        List<String> tables = lanceClient.listTableNames(tableName.getSchemaName());
        if (!tables.contains(tableName.getTableName())) {
            return null;
        }

        String datasetUri = lanceClient.resolveDatasetUri(tableName.getSchemaName(), tableName.getTableName());
        if (datasetUri == null) {
            return null;
        }

        List<String> tableId = buildTableId(tableName.getSchemaName(), tableName.getTableName());
        return new LanceTableHandle(
                connectorId,
                tableName.getSchemaName(),
                tableName.getTableName(),
                tableId,
                datasetUri);
    }

    @Override
    public ConnectorTableLayoutResult getTableLayoutForConstraint(
            ConnectorSession session,
            ConnectorTableHandle table,
            Constraint<ColumnHandle> constraint,
            Optional<Set<ColumnHandle>> desiredColumns)
    {
        LanceTableHandle tableHandle = (LanceTableHandle) table;
        ConnectorTableLayout layout = new ConnectorTableLayout(new LanceTableLayoutHandle(tableHandle));
        return new ConnectorTableLayoutResult(layout, constraint.getSummary());
    }

    @Override
    public ConnectorTableLayout getTableLayout(ConnectorSession session, ConnectorTableLayoutHandle handle)
    {
        return new ConnectorTableLayout(handle);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        LanceTableHandle lanceHandle = (LanceTableHandle) table;
        checkArgument(lanceHandle.getConnectorId().equals(connectorId),
                "tableHandle is not for this connector");
        return getTableMetadata(lanceHandle.getSchemaName(), lanceHandle.getTableName());
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, String schemaNameOrNull)
    {
        Set<String> schemaNames;
        if (schemaNameOrNull != null) {
            schemaNames = ImmutableSet.of(schemaNameOrNull);
        }
        else {
            schemaNames = ImmutableSet.copyOf(lanceClient.listSchemaNames());
        }

        ImmutableList.Builder<SchemaTableName> builder = ImmutableList.builder();
        for (String schemaName : schemaNames) {
            for (String tableName : lanceClient.listTableNames(schemaName)) {
                builder.add(new SchemaTableName(schemaName, tableName));
            }
        }
        return builder.build();
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceHandle = (LanceTableHandle) tableHandle;
        checkArgument(lanceHandle.getConnectorId().equals(connectorId),
                "tableHandle is not for this connector");

        Optional<Schema> schema = lanceClient.getTableSchema(lanceHandle.getSchemaName(), lanceHandle.getTableName());
        if (!schema.isPresent()) {
            throw new TableNotFoundException(lanceHandle.toSchemaTableName());
        }

        ImmutableMap.Builder<String, ColumnHandle> columnHandles = ImmutableMap.builder();
        List<Field> fields = schema.get().getFields();
        for (int i = 0; i < fields.size(); i++) {
            Field field = fields.get(i);
            try {
                Type type = LanceTypeUtils.fromArrowField(field);
                columnHandles.put(field.getName(),
                        new LanceColumnHandle(connectorId, field.getName(), type, i));
            }
            catch (UnsupportedOperationException e) {
                // Skip columns with unsupported types
            }
        }
        return columnHandles.build();
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        return ((LanceColumnHandle) columnHandle).toColumnMetadata();
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        requireNonNull(prefix, "prefix is null");
        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> columns = ImmutableMap.builder();
        for (SchemaTableName tableName : listTables(session, prefix)) {
            ConnectorTableMetadata tableMetadata = getTableMetadata(tableName.getSchemaName(), tableName.getTableName());
            if (tableMetadata != null) {
                columns.put(tableName, tableMetadata.getColumns());
            }
        }
        return columns.build();
    }

    // ===== Private helpers =====

    private ConnectorTableMetadata getTableMetadata(String schemaName, String tableName)
    {
        Optional<Schema> schema = lanceClient.getTableSchema(schemaName, tableName);
        if (!schema.isPresent()) {
            return null;
        }

        List<ColumnMetadata> columns = new ArrayList<>();
        for (Field field : schema.get().getFields()) {
            try {
                Type type = LanceTypeUtils.fromArrowField(field);
                columns.add(new ColumnMetadata(field.getName(), type));
            }
            catch (UnsupportedOperationException e) {
                // Skip columns with unsupported types
            }
        }
        return new ConnectorTableMetadata(new SchemaTableName(schemaName, tableName), columns);
    }

    private List<SchemaTableName> listTables(ConnectorSession session, SchemaTablePrefix prefix)
    {
        if (prefix.getSchemaName() == null) {
            return listTables(session, (String) null);
        }
        return ImmutableList.of(new SchemaTableName(prefix.getSchemaName(), prefix.getTableName()));
    }

    private List<String> buildTableId(String schemaName, String tableName)
    {
        ImmutableList.Builder<String> id = ImmutableList.builder();
        if (!LanceClient.DEFAULT_SCHEMA.equals(schemaName)) {
            id.add(schemaName);
        }
        id.add(tableName);
        return id.build();
    }
}
