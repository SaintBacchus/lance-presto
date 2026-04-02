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

import com.facebook.presto.spi.Plugin;
import com.facebook.presto.spi.connector.ConnectorFactory;
import org.testng.annotations.Test;

import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.assertThat;

public class TestLancePlugin
{
    @Test
    public void testCreateConnectorFactory()
    {
        LancePlugin plugin = new LancePlugin();
        Iterable<ConnectorFactory> factories = plugin.getConnectorFactories();
        assertThat(factories).hasSize(1);

        ConnectorFactory factory = factories.iterator().next();
        assertThat(factory.getName()).isEqualTo("lance");
    }

    @Test
    public void testServiceLoaderDiscovery()
    {
        ServiceLoader<Plugin> loader = ServiceLoader.load(Plugin.class, LancePlugin.class.getClassLoader());
        boolean found = false;
        for (Plugin plugin : loader) {
            if (plugin instanceof LancePlugin) {
                found = true;
                break;
            }
        }
        assertThat(found).as("LancePlugin should be discoverable via ServiceLoader").isTrue();
    }

    @Test
    public void testHandleResolverTypes()
    {
        LanceHandleResolver resolver = new LanceHandleResolver();
        assertThat(resolver.getTableHandleClass()).isEqualTo(LanceTableHandle.class);
        assertThat(resolver.getColumnHandleClass()).isEqualTo(LanceColumnHandle.class);
        assertThat(resolver.getSplitClass()).isEqualTo(LanceSplit.class);
        assertThat(resolver.getTableLayoutHandleClass()).isEqualTo(LanceTableLayoutHandle.class);
        assertThat(resolver.getTransactionHandleClass()).isEqualTo(LanceTransactionHandle.class);
    }
}
