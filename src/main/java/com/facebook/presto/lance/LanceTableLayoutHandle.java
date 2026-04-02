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

import com.facebook.presto.spi.ConnectorTableLayoutHandle;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Objects;

import static java.util.Objects.requireNonNull;

public class LanceTableLayoutHandle
        implements ConnectorTableLayoutHandle
{
    private final LanceTableHandle tableHandle;

    @JsonCreator
    public LanceTableLayoutHandle(@JsonProperty("tableHandle") LanceTableHandle tableHandle)
    {
        this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
    }

    @JsonProperty
    public LanceTableHandle getTableHandle()
    {
        return tableHandle;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LanceTableLayoutHandle that = (LanceTableLayoutHandle) o;
        return Objects.equals(tableHandle, that.tableHandle);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(tableHandle);
    }

    @Override
    public String toString()
    {
        return tableHandle.toString();
    }
}
