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

import com.facebook.presto.spi.SchemaTableName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceWritableTableHandle
{
    @Test
    public void testConstruction()
    {
        List<LanceColumnHandle> columns = List.of(
                new LanceColumnHandle("id", INTEGER, false, 0),
                new LanceColumnHandle("name", VARCHAR, true, 1));

        LanceWritableTableHandle handle = new LanceWritableTableHandle(
                new SchemaTableName("default", "test"),
                "/path/to/table",
                "{\"fields\":[]}",
                columns,
                List.of("test"),
                Map.of("key", "val"),
                true,
                "txn-123");

        assertThat(handle.getTableName()).isEqualTo(new SchemaTableName("default", "test"));
        assertThat(handle.getTablePath()).isEqualTo("/path/to/table");
        assertThat(handle.getSchemaJson()).isEqualTo("{\"fields\":[]}");
        assertThat(handle.getInputColumns()).hasSize(2);
        assertThat(handle.getTableId()).containsExactly("test");
        assertThat(handle.getStorageOptions()).containsEntry("key", "val");
        assertThat(handle.isForCreateTable()).isTrue();
        assertThat(handle.getTransactionId()).isEqualTo("txn-123");
    }

    @Test
    public void testInsertHandle()
    {
        LanceWritableTableHandle handle = new LanceWritableTableHandle(
                new SchemaTableName("s", "t"),
                "/p",
                "{}",
                List.of(),
                List.of("t"),
                Map.of(),
                false,
                "txn-456");

        assertThat(handle.isForCreateTable()).isFalse();
        assertThat(handle.getTransactionId()).isEqualTo("txn-456");
    }

    @Test
    public void testNullTransactionId()
    {
        LanceWritableTableHandle handle = new LanceWritableTableHandle(
                new SchemaTableName("s", "t"),
                "/p",
                "{}",
                List.of(),
                List.of("t"),
                Map.of(),
                true,
                null);

        assertThat(handle.getTransactionId()).isNull();
    }
}
