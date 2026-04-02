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

import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.TypeManager;
import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Scopes;

import java.util.Map;

import static com.facebook.airlift.configuration.ConfigBinder.configBinder;
import static java.util.Objects.requireNonNull;

public class LanceModule
        implements Module
{
    private final String connectorId;
    private final TypeManager typeManager;
    private final Map<String, String> catalogProperties;

    public LanceModule(String connectorId, TypeManager typeManager, Map<String, String> catalogProperties)
    {
        this.connectorId = requireNonNull(connectorId, "connectorId is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.catalogProperties = requireNonNull(catalogProperties, "catalogProperties is null");
    }

    @Override
    public void configure(Binder binder)
    {
        binder.bind(TypeManager.class).toInstance(typeManager);
        binder.bind(LanceConnectorId.class).toInstance(new LanceConnectorId(connectorId));
        binder.bind(LanceCatalogProperties.class).toInstance(new LanceCatalogProperties(catalogProperties));

        binder.bind(LanceConnector.class).in(Scopes.SINGLETON);
        binder.bind(LanceMetadata.class).in(Scopes.SINGLETON);
        binder.bind(LanceSplitManager.class).in(Scopes.SINGLETON);
        binder.bind(LanceRecordSetProvider.class).in(Scopes.SINGLETON);
        binder.bind(LanceClient.class).in(Scopes.SINGLETON);

        configBinder(binder).bindConfig(LanceConfig.class);
    }
}
