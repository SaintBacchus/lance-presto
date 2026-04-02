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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLanceTableHandle
{
    @Test
    public void testBasicConstruction()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "test_table", "/path/to/table.lance",
                List.of("test_table"), Map.of(), 1L);

        assertThat(handle.getSchemaName()).isEqualTo("default");
        assertThat(handle.getTableName()).isEqualTo("test_table");
        assertThat(handle.getTablePath()).isEqualTo("/path/to/table.lance");
        assertThat(handle.getTableId()).containsExactly("test_table");
        assertThat(handle.getDatasetVersion()).isEqualTo(1L);
    }

    @Test
    public void testSchemaTableName()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "myschema", "mytable", "/path", List.of("myschema", "mytable"), Map.of(), null);

        SchemaTableName stn = handle.getSchemaTableName();
        assertThat(stn.getSchemaName()).isEqualTo("myschema");
        assertThat(stn.getTableName()).isEqualTo("mytable");
    }

    @Test
    public void testWithLimit()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);

        assertThat(handle.getLimit()).isEqualTo(OptionalLong.empty());

        LanceTableHandle limited = handle.withLimit(100);
        assertThat(limited.getLimit()).isEqualTo(OptionalLong.of(100));
        assertThat(limited.getTableName()).isEqualTo("t");
    }

    @Test
    public void testWithDatasetVersion()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);

        assertThat(handle.getDatasetVersion()).isNull();

        LanceTableHandle versioned = handle.withDatasetVersion(42L);
        assertThat(versioned.getDatasetVersion()).isEqualTo(42L);
    }

    @Test
    public void testWithStorageOptions()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);

        Map<String, String> opts = Map.of("key", "value");
        LanceTableHandle updated = handle.withStorageOptions(opts);
        assertThat(updated.getStorageOptions()).containsEntry("key", "value");
    }

    @Test
    public void testStorageOptionsExpired()
    {
        Map<String, String> opts = new HashMap<>();
        opts.put("expires_at_millis", String.valueOf(System.currentTimeMillis() - 100_000));
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), opts, null);

        assertThat(handle.isStorageOptionsExpired()).isTrue();
    }

    @Test
    public void testStorageOptionsNotExpired()
    {
        Map<String, String> opts = new HashMap<>();
        opts.put("expires_at_millis", String.valueOf(System.currentTimeMillis() + 600_000));
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), opts, null);

        assertThat(handle.isStorageOptionsExpired()).isFalse();
    }

    @Test
    public void testEquality()
    {
        LanceTableHandle h1 = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        LanceTableHandle h2 = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        LanceTableHandle h3 = new LanceTableHandle("s", "other", "/p2", List.of("other"), Map.of(), 1L);

        assertThat(h1).isEqualTo(h2);
        assertThat(h1).isNotEqualTo(h3);
    }

    @Test
    public void testEqualsSameInstance()
    {
        LanceTableHandle h = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        assertThat(h).isEqualTo(h);
    }

    @Test
    public void testEqualsNullAndDifferentClass()
    {
        LanceTableHandle h = new LanceTableHandle("s", "t", "/p", List.of("t"), Map.of(), 1L);
        assertThat(h).isNotEqualTo(null);
        assertThat(h).isNotEqualTo("not a table handle");
    }

    @Test
    public void testJsonCreatorConstructor()
    {
        // This exercises the @JsonCreator constructor with Long limit parameter
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), Long.valueOf(50), 3L);
        assertThat(handle.getLimit()).isEqualTo(OptionalLong.of(50));
        assertThat(handle.getDatasetVersion()).isEqualTo(3L);
    }

    @Test
    public void testJsonCreatorConstructorNullLimit()
    {
        // null limit in JSON creator
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), (Long) null, 1L);
        assertThat(handle.getLimit()).isEqualTo(OptionalLong.empty());
    }

    @Test
    public void testJsonSerialization()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), OptionalLong.of(50), 3L);

        assertThat(handle.getLimitForJson()).isEqualTo(50L);
        assertThat(handle.getDatasetVersion()).isEqualTo(3L);
    }

    @Test
    public void testJsonSerializationNoLimit()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);

        assertThat(handle.getLimitForJson()).isNull();
    }

    @Test
    public void testToString()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "mytable", "/path", List.of("mytable"), Map.of(), 1L);
        String str = handle.toString();
        assertThat(str).contains("mytable");
        assertThat(str).contains("/path");
    }

    @Test
    public void testNoStorageOptionsExpiration()
    {
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), Map.of(), null);
        assertThat(handle.isStorageOptionsExpired()).isFalse();
    }

    @Test
    public void testInvalidExpirationFormat()
    {
        Map<String, String> opts = new HashMap<>();
        opts.put("expires_at_millis", "not_a_number");
        LanceTableHandle handle = new LanceTableHandle(
                "default", "t", "/p", List.of("t"), opts, null);
        assertThat(handle.isStorageOptionsExpired()).isFalse();
    }
}
