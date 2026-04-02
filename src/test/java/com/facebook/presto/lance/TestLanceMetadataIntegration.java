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

import com.facebook.airlift.json.JsonCodec;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.SchemaTableName;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URL;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Integration tests for LanceMetadata using real Lance datasets.
 * Corresponds to TestLanceMetadata in the lance-trino project.
 */
@TestInstance(PER_METHOD)
public class TestLanceMetadataIntegration
{
    private LanceRuntime runtime;
    private LanceMetadata metadata;
    private ConnectorSession session;

    @BeforeEach
    public void setUp()
    {
        URL lanceURL = Resources.getResource(TestLanceMetadataIntegration.class, "/example_db");
        assertThat(lanceURL).describedAs("example db is null").isNotNull();

        LanceConfig lanceConfig = new LanceConfig().setSingleLevelNs(true);
        Map<String, String> catalogProperties = ImmutableMap.of("lance.root", lanceURL.toString());
        runtime = new LanceRuntime(lanceConfig, catalogProperties);

        JsonCodec<LanceCommitTaskData> commitTaskDataCodec = JsonCodec.jsonCodec(LanceCommitTaskData.class);
        metadata = new LanceMetadata(runtime, lanceConfig, commitTaskDataCodec);

        session = mock(ConnectorSession.class);
        when(session.getUser()).thenReturn("test-user");
    }

    @Test
    public void testListSchemaNames()
    {
        assertThat(metadata.listSchemaNames(session))
                .containsExactlyElementsOf(ImmutableSet.of("default"));
    }

    @Test
    public void testGetTableHandle()
    {
        LanceTableHandle table1Handle = (LanceTableHandle) metadata.getTableHandle(
                session, new SchemaTableName("default", "test_table1"));
        assertThat(table1Handle).isNotNull();
        assertThat(table1Handle.getTableName()).isEqualTo("test_table1");
        assertThat(table1Handle.getSchemaName()).isEqualTo("default");
        assertThat(table1Handle.getTablePath()).contains("test_table1.lance");
        assertThat(table1Handle.getDatasetVersion()).isNotNull();

        LanceTableHandle table2Handle = (LanceTableHandle) metadata.getTableHandle(
                session, new SchemaTableName("default", "test_table2"));
        assertThat(table2Handle).isNotNull();
        assertThat(table2Handle.getTableName()).isEqualTo("test_table2");
        assertThat(table2Handle.getDatasetVersion()).isNotNull();
    }

    @Test
    public void testGetTableHandleNonExistent()
    {
        assertThat(metadata.getTableHandle(session, new SchemaTableName("default", "nonexistent"))).isNull();
        assertThat(metadata.getTableHandle(session, new SchemaTableName("other_schema", "test_table1"))).isNull();
        assertThat(metadata.getTableHandle(session, new SchemaTableName("unknown", "unknown"))).isNull();
    }

    @Test
    public void testGetColumnHandles()
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, new SchemaTableName("default", "test_table1"));
        assertThat(tableHandle).isNotNull();

        Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, tableHandle);
        assertThat(columnHandles).containsKeys("x", "y", "b", "c");
        assertThat(columnHandles).hasSize(4);

        LanceColumnHandle xHandle = (LanceColumnHandle) columnHandles.get("x");
        assertThat(xHandle.getPrestoType()).isEqualTo(BIGINT);
        assertThat(xHandle.getFieldId()).isEqualTo(0);

        LanceColumnHandle bHandle = (LanceColumnHandle) columnHandles.get("b");
        assertThat(bHandle.getPrestoType()).isEqualTo(BIGINT);
        assertThat(bHandle.getFieldId()).isEqualTo(2);
    }

    @Test
    public void testGetTableMetadata()
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, new SchemaTableName("default", "test_table1"));
        assertThat(tableHandle).isNotNull();

        ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(session, tableHandle);
        assertThat(tableMetadata.getTable()).isEqualTo(new SchemaTableName("default", "test_table1"));

        List<String> columnNames = tableMetadata.getColumns().stream()
                .map(ColumnMetadata::getName)
                .collect(Collectors.toList());
        assertThat(columnNames).containsExactly("x", "y", "b", "c");

        for (ColumnMetadata col : tableMetadata.getColumns()) {
            assertThat(col.getType()).isEqualTo(BIGINT);
        }
    }

    @Test
    public void testGetColumnMetadata()
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, new SchemaTableName("default", "test_table1"));
        Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, tableHandle);

        ColumnMetadata xMeta = metadata.getColumnMetadata(session, tableHandle, columnHandles.get("x"));
        assertThat(xMeta.getName()).isEqualTo("x");
        assertThat(xMeta.getType()).isEqualTo(BIGINT);
    }

    @Test
    public void testListTables()
    {
        List<SchemaTableName> tables = metadata.listTables(session, Optional.empty());
        Set<String> tableNames = tables.stream().map(SchemaTableName::getTableName).collect(Collectors.toSet());
        assertThat(tableNames).contains("test_table1", "test_table2");

        List<SchemaTableName> defaultTables = metadata.listTables(session, Optional.of("default"));
        assertThat(defaultTables).isNotEmpty();
        assertThat(defaultTables.stream().allMatch(t -> t.getSchemaName().equals("default"))).isTrue();
    }

    @Test
    public void testListTableColumns()
    {
        Map<SchemaTableName, List<ColumnMetadata>> allColumns = metadata.listTableColumns(
                session, new com.facebook.presto.spi.SchemaTablePrefix("default"));
        assertThat(allColumns).isNotEmpty();
        assertThat(allColumns).containsKey(new SchemaTableName("default", "test_table1"));

        List<ColumnMetadata> table1Columns = allColumns.get(new SchemaTableName("default", "test_table1"));
        assertThat(table1Columns).hasSize(4);
    }

    @Test
    public void testGetTableLayouts()
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, new SchemaTableName("default", "test_table1"));
        assertThat(tableHandle).isNotNull();

        var layouts = metadata.getTableLayouts(session, tableHandle,
                new com.facebook.presto.spi.Constraint<>(com.facebook.presto.common.predicate.TupleDomain.all()),
                Optional.empty());
        assertThat(layouts).hasSize(1);

        var layoutHandle = layouts.get(0).getTableLayout().getHandle();
        assertThat(layoutHandle).isInstanceOf(LanceTableLayoutHandle.class);
        assertThat(((LanceTableLayoutHandle) layoutHandle).getTableHandle()).isEqualTo(tableHandle);
    }
}
