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

import com.facebook.airlift.log.Logger;
import com.facebook.presto.common.Page;
import com.facebook.presto.common.PageBuilder;
import com.facebook.presto.spi.ConnectorPageSource;
import org.apache.arrow.memory.BufferAllocator;
import org.lance.Dataset;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;

import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;

public class LanceFragmentPageSource
        implements ConnectorPageSource
{
    private static final Logger log = Logger.get(LanceFragmentPageSource.class);

    private final LanceTableHandle tableHandle;
    private final AtomicLong readBytes = new AtomicLong();
    private final AtomicBoolean isFinished = new AtomicBoolean();
    private final LanceArrowToPageScanner lanceArrowToPageScanner;
    private final BufferAllocator bufferAllocator;
    private final PageBuilder pageBuilder;

    public LanceFragmentPageSource(
            LanceTableHandle tableHandle,
            List<LanceColumnHandle> columns,
            List<Integer> fragments,
            Map<String, String> storageOptions,
            int readBatchSize,
            String userIdentity,
            LanceRuntime runtime)
    {
        this.tableHandle = tableHandle;
        this.bufferAllocator = runtime.getAllocator().newChildAllocator(tableHandle.getTableName(), 0, Long.MAX_VALUE);

        ScannerFactory scannerFactory = new FragmentScannerFactory(fragments, readBatchSize, runtime);

        this.lanceArrowToPageScanner = new LanceArrowToPageScanner(
                bufferAllocator,
                tableHandle.getTablePath(),
                columns,
                scannerFactory,
                storageOptions,
                tableHandle.getLimit(),
                userIdentity,
                tableHandle.getDatasetVersion());

        this.pageBuilder = new PageBuilder(columns.stream().map(LanceColumnHandle::getPrestoType).collect(toImmutableList()));
        this.isFinished.set(false);
    }

    @Override
    public long getCompletedBytes()
    {
        return readBytes.get();
    }

    @Override
    public long getCompletedPositions()
    {
        return 0;
    }

    @Override
    public long getReadTimeNanos()
    {
        return 0L;
    }

    @Override
    public boolean isFinished()
    {
        return isFinished.get();
    }

    @Override
    public Page getNextPage()
    {
        if (pageBuilder.isFull()) {
            pageBuilder.reset();
        }
        if (!lanceArrowToPageScanner.read()) {
            isFinished.set(true);
            return null;
        }
        readBytes.addAndGet(lanceArrowToPageScanner.getLastBatchBytes());
        lanceArrowToPageScanner.convert(pageBuilder);
        Page page = pageBuilder.build();
        pageBuilder.reset();
        return page;
    }

    @Override
    public long getSystemMemoryUsage()
    {
        return 0L;
    }

    @Override
    public void close()
    {
        lanceArrowToPageScanner.close();
        bufferAllocator.close();
    }

    public static class FragmentScannerFactory
            implements ScannerFactory
    {
        private final List<Integer> fragmentIds;
        private final int readBatchSize;
        private final LanceRuntime runtime;
        private LanceScanner lanceScanner;

        public FragmentScannerFactory(List<Integer> fragmentIds, int readBatchSize, LanceRuntime runtime)
        {
            this.fragmentIds = fragmentIds;
            this.readBatchSize = readBatchSize;
            this.runtime = runtime;
        }

        @Override
        public LanceScanner open(String tablePath, BufferAllocator allocator, List<String> columns,
                Map<String, String> storageOptions, OptionalLong limit,
                String userIdentity, Long datasetVersion)
        {
            ScanOptions.Builder optionsBuilder = new ScanOptions.Builder();
            if (!columns.isEmpty()) {
                optionsBuilder.columns(columns);
            }
            optionsBuilder.batchSize(readBatchSize);
            limit.ifPresent(optionsBuilder::limit);

            this.lanceScanner = runtime.openDatasetScanner(
                    userIdentity, tablePath, datasetVersion, fragmentIds, optionsBuilder.build(), storageOptions);
            return lanceScanner;
        }

        @Override
        public void close()
        {
            try {
                if (lanceScanner != null) {
                    lanceScanner.close();
                }
            }
            catch (Exception e) {
                log.warn("error while closing lance scanner: %s", e.getMessage());
            }
        }
    }
}
