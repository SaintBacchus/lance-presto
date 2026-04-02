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

import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.lance.Fragment;

import java.net.URL;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

/**
 * Integration tests for LanceRuntime using real Lance datasets.
 */
@TestInstance(PER_METHOD)
public class TestLanceRuntimeIntegration
{
    private LanceRuntime runtime;
    private String testTablePath;

    @BeforeEach
    public void setUp()
    {
        URL lanceURL = Resources.getResource(TestLanceRuntimeIntegration.class, "/example_db");
        assertThat(lanceURL).isNotNull();

        LanceConfig lanceConfig = new LanceConfig().setSingleLevelNs(true);
        Map<String, String> catalogProperties = ImmutableMap.of("lance.root", lanceURL.toString());
        runtime = new LanceRuntime(lanceConfig, catalogProperties);
        testTablePath = lanceURL.toString() + "/test_table1.lance";
    }

    @Test
    public void testGetSchema()
    {
        var schema = runtime.getSchema(null, testTablePath, null, Collections.emptyMap());
        assertThat(schema).isNotNull();
        assertThat(schema.getFields()).hasSize(4);
        assertThat(schema.getFields().get(0).getName()).isEqualTo("x");
    }

    @Test
    public void testGetColumnHandles()
    {
        Map<String, ColumnHandle> handles = runtime.getColumnHandles(null, testTablePath, null, Collections.emptyMap());
        assertThat(handles).hasSize(4);
        assertThat(handles).containsKeys("x", "y", "b", "c");

        LanceColumnHandle xHandle = (LanceColumnHandle) handles.get("x");
        assertThat(xHandle.getPrestoType()).isEqualTo(BIGINT);
    }

    @Test
    public void testGetColumnHandleList()
    {
        List<LanceColumnHandle> columns = runtime.getColumnHandleList(null, testTablePath, null, Collections.emptyMap());
        assertThat(columns).hasSize(4);
        assertThat(columns.stream().map(LanceColumnHandle::getName).toList())
                .containsExactly("x", "y", "b", "c");
    }

    @Test
    public void testGetColumnMetadata()
    {
        List<ColumnMetadata> metadata = runtime.getColumnMetadata(null, testTablePath, null, Collections.emptyMap());
        assertThat(metadata).hasSize(4);
        assertThat(metadata.get(0).getName()).isEqualTo("x");
        assertThat(metadata.get(0).getType()).isEqualTo(BIGINT);
    }

    @Test
    public void testGetFragments()
    {
        List<Fragment> fragments = runtime.getFragments(null, testTablePath, null, Collections.emptyMap());
        assertThat(fragments).isNotEmpty();
        assertThat(fragments.size()).isGreaterThanOrEqualTo(2);
    }

    @Test
    public void testGetLatestVersion()
    {
        long version = runtime.getLatestVersion(null, testTablePath, Collections.emptyMap());
        assertThat(version).isGreaterThan(0);
    }

    @Test
    public void testGetManifestSummary()
    {
        var summary = runtime.getManifestSummary(null, testTablePath, null, Collections.emptyMap());
        assertThat(summary).isNotNull();
        assertThat(summary.getTotalRows()).isGreaterThan(0);
    }

    @Test
    public void testNamespaceConfig()
    {
        assertThat(runtime.isSingleLevelNs()).isTrue();
        assertThat(runtime.getParentPrefix()).isEmpty();
        assertThat(runtime.getAllocator()).isNotNull();
        assertThat(runtime.getNamespace()).isNotNull();
    }

    @Test
    public void testGetTableId()
    {
        List<String> tableId = runtime.getTableId("default", "test_table1");
        assertThat(tableId).containsExactly("test_table1");
    }

    @Test
    public void testTrinoSchemaToLanceNamespace()
    {
        // In single-level mode, returns empty list
        List<String> ns = runtime.trinoSchemaToLanceNamespace("default");
        assertThat(ns).isEmpty();
    }

    @Test
    public void testInvalidate()
    {
        // Should not throw
        runtime.invalidate("test-user", testTablePath);
    }

    @Test
    public void testClose()
    {
        // Create a separate runtime to test close
        URL lanceURL = Resources.getResource(TestLanceRuntimeIntegration.class, "/example_db");
        LanceConfig config = new LanceConfig().setSingleLevelNs(true);
        LanceRuntime r = new LanceRuntime(config, ImmutableMap.of("lance.root", lanceURL.toString()));
        r.close(); // Should not throw
    }
}
