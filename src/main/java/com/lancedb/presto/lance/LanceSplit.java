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

import com.facebook.presto.spi.ConnectorSplit;
import com.facebook.presto.spi.HostAddress;
import com.facebook.presto.spi.NodeProvider;
import com.facebook.presto.spi.schedule.NodeSelectionStrategy;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;

import static com.facebook.presto.spi.schedule.NodeSelectionStrategy.NO_PREFERENCE;
import static java.util.Objects.requireNonNull;

/**
 * Represents a single split of a Lance dataset, corresponding to one or more Lance fragments.
 */
public class LanceSplit
        implements ConnectorSplit
{
    private final String datasetUri;
    private final List<Integer> fragmentIds;

    @JsonCreator
    public LanceSplit(
            @JsonProperty("datasetUri") String datasetUri,
            @JsonProperty("fragmentIds") List<Integer> fragmentIds)
    {
        this.datasetUri = requireNonNull(datasetUri, "datasetUri is null");
        this.fragmentIds = ImmutableList.copyOf(requireNonNull(fragmentIds, "fragmentIds is null"));
    }

    @JsonProperty
    public String getDatasetUri()
    {
        return datasetUri;
    }

    @JsonProperty
    public List<Integer> getFragmentIds()
    {
        return fragmentIds;
    }

    @Override
    public NodeSelectionStrategy getNodeSelectionStrategy()
    {
        return NO_PREFERENCE;
    }

    @Override
    public List<HostAddress> getPreferredNodes(NodeProvider nodeProvider)
    {
        return ImmutableList.of();
    }

    @Override
    public Object getInfo()
    {
        return this;
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        LanceSplit other = (LanceSplit) obj;
        return Objects.equals(datasetUri, other.datasetUri)
                && Objects.equals(fragmentIds, other.fragmentIds);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(datasetUri, fragmentIds);
    }

    @Override
    public String toString()
    {
        return datasetUri + ":" + fragmentIds;
    }
}
