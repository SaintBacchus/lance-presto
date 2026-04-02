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
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorSplit;
import com.facebook.presto.spi.RecordSet;
import com.facebook.presto.spi.connector.ConnectorRecordSetProvider;
import com.facebook.presto.spi.connector.ConnectorTransactionHandle;
import com.google.common.collect.ImmutableList;

import javax.inject.Inject;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class LanceRecordSetProvider
        implements ConnectorRecordSetProvider
{
    private final String connectorId;
    private final LanceClient lanceClient;
    private final LanceConfig config;

    @Inject
    public LanceRecordSetProvider(LanceConnectorId connectorId, LanceClient lanceClient, LanceConfig config)
    {
        this.connectorId = requireNonNull(connectorId, "connectorId is null").toString();
        this.lanceClient = requireNonNull(lanceClient, "lanceClient is null");
        this.config = requireNonNull(config, "config is null");
    }

    @Override
    public RecordSet getRecordSet(
            ConnectorTransactionHandle transactionHandle,
            ConnectorSession session,
            ConnectorSplit split,
            List<? extends ColumnHandle> columns)
    {
        requireNonNull(split, "split is null");
        LanceSplit lanceSplit = (LanceSplit) split;

        ImmutableList.Builder<LanceColumnHandle> handles = ImmutableList.builder();
        for (ColumnHandle handle : columns) {
            handles.add((LanceColumnHandle) handle);
        }

        return new LanceRecordSet(lanceSplit, handles.build(), lanceClient, config);
    }
}
