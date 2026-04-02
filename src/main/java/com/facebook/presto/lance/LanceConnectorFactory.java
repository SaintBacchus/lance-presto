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

import com.facebook.airlift.bootstrap.Bootstrap;
import com.facebook.airlift.json.JsonModule;
import com.facebook.presto.spi.ConnectorHandleResolver;
import com.facebook.presto.spi.connector.Connector;
import com.facebook.presto.spi.connector.ConnectorContext;
import com.facebook.presto.spi.connector.ConnectorFactory;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import com.google.inject.TypeLiteral;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;

public class LanceConnectorFactory
        implements ConnectorFactory
{
    private static final Set<String> KNOWN_CONFIG_PROPERTIES = ImmutableSet.of(
            "lance.impl",
            "lance.max_rows_per_file",
            "lance.max_rows_per_group",
            "lance.write_batch_size",
            "lance.single_level_ns",
            "lance.parent");

    @Override
    public String getName()
    {
        return "lance";
    }

    @Override
    public ConnectorHandleResolver getHandleResolver()
    {
        return new LanceHandleResolver();
    }

    @Override
    public Connector create(String catalogName, Map<String, String> config, ConnectorContext context)
    {
        requireNonNull(catalogName, "catalogName is null");
        requireNonNull(config, "config is null");

        Map<String, String> catalogProperties = ImmutableMap.copyOf(config);

        Map<String, String> knownProperties = new HashMap<>();
        for (Map.Entry<String, String> entry : config.entrySet()) {
            if (KNOWN_CONFIG_PROPERTIES.contains(entry.getKey())) {
                knownProperties.put(entry.getKey(), entry.getValue());
            }
        }

        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new LanceModule(),
                binder -> binder.bind(new TypeLiteral<Map<String, String>>() {})
                        .annotatedWith(LanceNamespaceProperties.class)
                        .toInstance(catalogProperties));

        Injector injector = app
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(knownProperties)
                .initialize();

        return injector.getInstance(LanceConnector.class);
    }
}
