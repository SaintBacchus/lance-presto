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

import com.google.common.collect.ImmutableMap;

import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Holds all catalog-level properties for the Lance connector,
 * making them available for injection into the Lance namespace implementation.
 */
public final class LanceCatalogProperties
{
    private final Map<String, String> properties;

    public LanceCatalogProperties(Map<String, String> properties)
    {
        this.properties = ImmutableMap.copyOf(requireNonNull(properties, "properties is null"));
    }

    public Map<String, String> getProperties()
    {
        return properties;
    }
}
