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

import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorSplit;
import com.facebook.presto.spi.ConnectorSplitSource;
import com.facebook.presto.spi.ConnectorTableLayoutHandle;
import com.facebook.presto.spi.FixedSplitSource;
import com.facebook.presto.spi.connector.ConnectorSplitManager;
import com.facebook.presto.spi.connector.ConnectorTransactionHandle;
import com.google.common.collect.ImmutableList;

import javax.inject.Inject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

public class LanceSplitManager
        implements ConnectorSplitManager
{
    private final LanceClient lanceClient;

    @Inject
    public LanceSplitManager(LanceClient lanceClient)
    {
        this.lanceClient = requireNonNull(lanceClient, "lanceClient is null");
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession session,
            ConnectorTableLayoutHandle layout,
            SplitSchedulingContext splitSchedulingContext)
    {
        LanceTableLayoutHandle layoutHandle = (LanceTableLayoutHandle) layout;
        LanceTableHandle tableHandle = layoutHandle.getTable();

        String datasetUri = tableHandle.getDatasetUri();
        checkState(datasetUri != null,
                "Dataset URI is null for table %s.%s",
                tableHandle.getSchemaName(),
                tableHandle.getTableName());

        Map<String, String> storageOptions = lanceClient.getStorageOptions(
                tableHandle.getSchemaName(),
                tableHandle.getTableName());

        List<Integer> fragmentIds = lanceClient.getFragmentIds(datasetUri, storageOptions);

        if (fragmentIds.isEmpty()) {
            // Return a single empty split for tables with no data yet
            return new FixedSplitSource(ImmutableList.of(new LanceSplit(datasetUri, ImmutableList.of())));
        }

        // Create one split per fragment for maximum parallelism
        List<ConnectorSplit> splits = new ArrayList<>();
        for (Integer fragmentId : fragmentIds) {
            splits.add(new LanceSplit(datasetUri, ImmutableList.of(fragmentId)));
        }

        return new FixedSplitSource(splits);
    }
}
