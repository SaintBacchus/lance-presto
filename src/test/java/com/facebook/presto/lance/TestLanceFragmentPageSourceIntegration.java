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
import com.facebook.presto.common.Page;
import com.facebook.presto.common.block.Block;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorSplit;
import com.facebook.presto.spi.ConnectorSplitSource;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.SchemaTableName;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URL;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Integration tests for LanceFragmentPageSource using real Lance datasets.
 * Corresponds to TestLanceFragmentPageSource in the lance-trino project.
 */
@TestInstance(PER_METHOD)
public class TestLanceFragmentPageSourceIntegration
{
    private static final SchemaTableName TEST_TABLE_1 = new SchemaTableName("default", "test_table1");

    private LanceMetadata metadata;
    private LanceSplitManager splitManager;
    private LanceRuntime runtime;
    private ConnectorSession session;

    @BeforeEach
    public void setUp()
    {
        URL lanceURL = Resources.getResource(TestLanceFragmentPageSourceIntegration.class, "/example_db");
        assertThat(lanceURL).describedAs("example db is null").isNotNull();

        LanceConfig lanceConfig = new LanceConfig().setSingleLevelNs(true);
        Map<String, String> catalogProperties = ImmutableMap.of("lance.root", lanceURL.toString());
        runtime = new LanceRuntime(lanceConfig, catalogProperties);

        JsonCodec<LanceCommitTaskData> commitTaskDataCodec = JsonCodec.jsonCodec(LanceCommitTaskData.class);
        metadata = new LanceMetadata(runtime, lanceConfig, commitTaskDataCodec);
        splitManager = new LanceSplitManager(runtime);

        session = mock(ConnectorSession.class);
        when(session.getUser()).thenReturn("test-user");
    }

    @Test
    public void testFragmentScan()
            throws ExecutionException, InterruptedException
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, TEST_TABLE_1);
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(lanceTableHandle);

        ConnectorSplitSource splitSource = splitManager.getSplits(
                null, session, layoutHandle, null);
        ConnectorSplitSource.ConnectorSplitBatch batch = splitSource.getNextBatch(com.facebook.presto.spi.connector.NotPartitionedPartitionHandle.NOT_PARTITIONED, 10).get();
        assertThat(batch.getSplits()).isNotEmpty();

        LanceSplit lanceSplit = (LanceSplit) batch.getSplits().get(0);
        List<LanceColumnHandle> columns = runtime.getColumnHandleList(
                null, lanceTableHandle.getTablePath(), null, Collections.emptyMap());

        try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                lanceTableHandle, columns, lanceSplit.getFragments(),
                Collections.emptyMap(), 8192, null, runtime)) {
            Page page = pageSource.getNextPage();

            // assert row/column count
            assertThat(page.getChannelCount()).isEqualTo(4);
            assertThat(page.getPositionCount()).isEqualTo(2);

            // assert block content - x column
            Block block = page.getBlock(0);
            assertThat(BIGINT.getLong(block, 0)).isEqualTo(0L);

            // assert block content - y column
            block = page.getBlock(1);
            assertThat(BIGINT.getLong(block, 1)).isEqualTo(2L);

            // assert no second page from this split
            page = pageSource.getNextPage();
            assertThat(page).isNull();
            assertThat(pageSource.isFinished()).isTrue();
        }
    }

    @Test
    public void testColumnProjection()
            throws ExecutionException, InterruptedException
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, TEST_TABLE_1);
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(lanceTableHandle);

        ConnectorSplitSource splitSource = splitManager.getSplits(null, session, layoutHandle, null);
        ConnectorSplitSource.ConnectorSplitBatch batch = splitSource.getNextBatch(com.facebook.presto.spi.connector.NotPartitionedPartitionHandle.NOT_PARTITIONED, 10).get();
        LanceSplit lanceSplit = (LanceSplit) batch.getSplits().get(0);

        List<LanceColumnHandle> allColumns = runtime.getColumnHandleList(
                null, lanceTableHandle.getTablePath(), null, Collections.emptyMap());
        LanceColumnHandle colB = allColumns.stream().filter(c -> c.getName().equals("b")).findFirst().orElseThrow();
        LanceColumnHandle colX = allColumns.stream().filter(c -> c.getName().equals("x")).findFirst().orElseThrow();

        // Request columns in order: [b, x] - different from schema order [x, y, b, c]
        List<LanceColumnHandle> projectedColumns = List.of(colB, colX);

        try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                lanceTableHandle, projectedColumns, lanceSplit.getFragments(),
                Collections.emptyMap(), 8192, null, runtime)) {
            Page page = pageSource.getNextPage();

            assertThat(page.getChannelCount()).isEqualTo(2);
            assertThat(page.getPositionCount()).isEqualTo(2);

            // Block 0 should contain b's data: [0, 3]
            Block bBlock = page.getBlock(0);
            assertThat(BIGINT.getLong(bBlock, 0)).isEqualTo(0L);
            assertThat(BIGINT.getLong(bBlock, 1)).isEqualTo(3L);

            // Block 1 should contain x's data: [0, 1]
            Block xBlock = page.getBlock(1);
            assertThat(BIGINT.getLong(xBlock, 0)).isEqualTo(0L);
            assertThat(BIGINT.getLong(xBlock, 1)).isEqualTo(1L);
        }
    }

    @Test
    public void testPartialColumnProjection()
            throws ExecutionException, InterruptedException
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, TEST_TABLE_1);
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(lanceTableHandle);

        ConnectorSplitSource splitSource = splitManager.getSplits(null, session, layoutHandle, null);
        ConnectorSplitSource.ConnectorSplitBatch batch = splitSource.getNextBatch(com.facebook.presto.spi.connector.NotPartitionedPartitionHandle.NOT_PARTITIONED, 10).get();
        LanceSplit lanceSplit = (LanceSplit) batch.getSplits().get(0);

        List<LanceColumnHandle> allColumns = runtime.getColumnHandleList(
                null, lanceTableHandle.getTablePath(), null, Collections.emptyMap());
        LanceColumnHandle colX = allColumns.stream().filter(c -> c.getName().equals("x")).findFirst().orElseThrow();
        LanceColumnHandle colC = allColumns.stream().filter(c -> c.getName().equals("c")).findFirst().orElseThrow();

        // Request only c and x (reversed from schema order)
        List<LanceColumnHandle> projectedColumns = List.of(colC, colX);

        try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                lanceTableHandle, projectedColumns, lanceSplit.getFragments(),
                Collections.emptyMap(), 8192, null, runtime)) {
            Page page = pageSource.getNextPage();

            assertThat(page.getChannelCount()).isEqualTo(2);
            assertThat(page.getPositionCount()).isEqualTo(2);

            // Block 0 should be c: [0, -1]
            Block cBlock = page.getBlock(0);
            assertThat(BIGINT.getLong(cBlock, 0)).isEqualTo(0L);
            assertThat(BIGINT.getLong(cBlock, 1)).isEqualTo(-1L);

            // Block 1 should be x: [0, 1]
            Block xBlock = page.getBlock(1);
            assertThat(BIGINT.getLong(xBlock, 0)).isEqualTo(0L);
            assertThat(BIGINT.getLong(xBlock, 1)).isEqualTo(1L);
        }
    }

    @Test
    public void testPageSourceMetrics()
            throws ExecutionException, InterruptedException
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, TEST_TABLE_1);
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(lanceTableHandle);

        ConnectorSplitSource splitSource = splitManager.getSplits(null, session, layoutHandle, null);
        ConnectorSplitSource.ConnectorSplitBatch batch = splitSource.getNextBatch(com.facebook.presto.spi.connector.NotPartitionedPartitionHandle.NOT_PARTITIONED, 10).get();
        LanceSplit lanceSplit = (LanceSplit) batch.getSplits().get(0);

        List<LanceColumnHandle> columns = runtime.getColumnHandleList(
                null, lanceTableHandle.getTablePath(), null, Collections.emptyMap());

        try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                lanceTableHandle, columns, lanceSplit.getFragments(),
                Collections.emptyMap(), 8192, null, runtime)) {
            assertThat(pageSource.isFinished()).isFalse();
            assertThat(pageSource.getCompletedBytes()).isEqualTo(0);

            Page page = pageSource.getNextPage();
            assertThat(page).isNotNull();
            assertThat(pageSource.getCompletedBytes()).isGreaterThan(0);

            // Read until finished
            while (pageSource.getNextPage() != null) {
                // drain
            }
            assertThat(pageSource.isFinished()).isTrue();
        }
    }

    @Test
    public void testMultipleSplits()
            throws ExecutionException, InterruptedException
    {
        ConnectorTableHandle tableHandle = metadata.getTableHandle(session, TEST_TABLE_1);
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        LanceTableLayoutHandle layoutHandle = new LanceTableLayoutHandle(lanceTableHandle);

        ConnectorSplitSource splitSource = splitManager.getSplits(null, session, layoutHandle, null);
        ConnectorSplitSource.ConnectorSplitBatch batch = splitSource.getNextBatch(com.facebook.presto.spi.connector.NotPartitionedPartitionHandle.NOT_PARTITIONED, 100).get();

        // test_table1 should have multiple fragments/splits
        assertThat(batch.getSplits().size()).isGreaterThanOrEqualTo(2);

        // Read all splits and count total rows
        long totalRows = 0;
        for (ConnectorSplit split : batch.getSplits()) {
            LanceSplit lanceSplit = (LanceSplit) split;
            List<LanceColumnHandle> columns = runtime.getColumnHandleList(
                    null, lanceTableHandle.getTablePath(), null, Collections.emptyMap());

            try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                    lanceTableHandle, columns, lanceSplit.getFragments(),
                    Collections.emptyMap(), 8192, null, runtime)) {
                Page page;
                while ((page = pageSource.getNextPage()) != null) {
                    totalRows += page.getPositionCount();
                }
            }
        }

        // test_table1 has data across multiple fragments
        assertThat(totalRows).isGreaterThan(0);
    }
}
