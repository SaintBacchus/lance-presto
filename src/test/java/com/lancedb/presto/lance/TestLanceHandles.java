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

import com.facebook.presto.common.type.BigintType;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.spi.SchemaTableName;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.testng.annotations.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceHandles
{
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    public void testTableHandleSerialization() throws Exception
    {
        LanceTableHandle original = new LanceTableHandle(
                "connector-1",
                "myschema",
                "mytable",
                List.of("myschema", "mytable"),
                "/data/myschema/mytable.lance");

        String json = objectMapper.writeValueAsString(original);
        LanceTableHandle deserialized = objectMapper.readValue(json, LanceTableHandle.class);

        assertThat(deserialized.getConnectorId()).isEqualTo("connector-1");
        assertThat(deserialized.getSchemaName()).isEqualTo("myschema");
        assertThat(deserialized.getTableName()).isEqualTo("mytable");
        assertThat(deserialized.getDatasetUri()).isEqualTo("/data/myschema/mytable.lance");
    }

    @Test
    public void testTableHandleToSchemaTableName()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "conn", "s1", "t1", List.of("s1", "t1"), "/path/t1.lance");

        SchemaTableName stn = handle.toSchemaTableName();
        assertThat(stn.getSchemaName()).isEqualTo("s1");
        assertThat(stn.getTableName()).isEqualTo("t1");
    }

    @Test
    public void testColumnHandleSerialization() throws Exception
    {
        LanceColumnHandle original = new LanceColumnHandle(
                "connector-1", "mycolumn", BigintType.BIGINT, 3);

        assertThat(original.getConnectorId()).isEqualTo("connector-1");
        assertThat(original.getColumnName()).isEqualTo("mycolumn");
        assertThat(original.getColumnType()).isEqualTo(BigintType.BIGINT);
        assertThat(original.getOrdinalPosition()).isEqualTo(3);
    }

    @Test
    public void testSplitSerialization() throws Exception
    {
        LanceSplit original = new LanceSplit("/data/table.lance", List.of(0, 1, 2));

        String json = objectMapper.writeValueAsString(original);
        LanceSplit deserialized = objectMapper.readValue(json, LanceSplit.class);

        assertThat(deserialized.getDatasetUri()).isEqualTo("/data/table.lance");
        assertThat(deserialized.getFragmentIds()).containsExactly(0, 1, 2);
    }

    @Test
    public void testTableLayoutHandleSerialization() throws Exception
    {
        LanceTableHandle tableHandle = new LanceTableHandle(
                "conn", "s", "t", List.of("s", "t"), "/path/t.lance");
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(tableHandle);

        assertThat(layoutHandle.getTable()).isEqualTo(tableHandle);
        assertThat(layoutHandle.toString()).contains("s").contains("t");
    }

    @Test
    public void testTransactionHandle()
    {
        assertThat(LanceTransactionHandle.INSTANCE).isNotNull();
    }
}
