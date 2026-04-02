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
import com.facebook.airlift.log.Logger;
import com.facebook.presto.common.predicate.TupleDomain;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorInsertTableHandle;
import com.facebook.presto.spi.ConnectorNewTableLayout;
import com.facebook.presto.spi.ConnectorOutputTableHandle;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.ConnectorTableLayout;
import com.facebook.presto.spi.ConnectorTableLayoutHandle;
import com.facebook.presto.spi.ConnectorTableLayoutResult;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.Constraint;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.SchemaTableName;
import com.facebook.presto.spi.SchemaTablePrefix;
import com.facebook.presto.spi.connector.ConnectorMetadata;
import com.facebook.presto.spi.connector.ConnectorOutputMetadata;
import com.facebook.presto.spi.statistics.ComputedStatistics;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.FragmentMetadata;
import org.lance.ReadOptions;
import org.lance.SourcedTransaction;
import org.lance.Transaction;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.ListTablesResponse;
import org.lance.namespace.model.NamespaceExistsRequest;
import org.lance.operation.Append;
import org.lance.operation.Overwrite;

import javax.inject.Inject;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static com.facebook.presto.spi.StandardErrorCode.ALREADY_EXISTS;
import static com.facebook.presto.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public class LanceMetadata
        implements ConnectorMetadata
{
    private static final Logger log = Logger.get(LanceMetadata.class);
    private static final ConcurrentMap<String, Dataset> transactionDatasets = new ConcurrentHashMap<>();

    private final LanceRuntime runtime;
    private final LanceConfig lanceConfig;
    private final JsonCodec<LanceCommitTaskData> commitTaskDataCodec;

    @Inject
    public LanceMetadata(
            LanceRuntime runtime,
            LanceConfig lanceConfig,
            JsonCodec<LanceCommitTaskData> commitTaskDataCodec)
    {
        this.runtime = requireNonNull(runtime, "runtime is null");
        this.lanceConfig = requireNonNull(lanceConfig, "lanceConfig is null");
        this.commitTaskDataCodec = requireNonNull(commitTaskDataCodec, "commitTaskDataCodec is null");
    }

    // ===== Schema/Namespace Operations =====

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        if (runtime.isSingleLevelNs()) {
            return List.of(LanceRuntime.DEFAULT_SCHEMA);
        }

        ListNamespacesRequest request = new ListNamespacesRequest();
        if (runtime.getParentPrefix().isPresent()) {
            request.setId(runtime.getParentPrefix().get());
        }
        ListNamespacesResponse response = getNamespace().listNamespaces(request);
        Set<String> namespaces = response.getNamespaces();
        if (namespaces == null || namespaces.isEmpty()) {
            return Collections.emptyList();
        }
        return namespaces.stream().collect(toImmutableList());
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties)
    {
        if (runtime.isSingleLevelNs()) {
            throw new PrestoException(NOT_SUPPORTED, "This connector does not support creating schemas");
        }

        List<String> namespaceId = runtime.trinoSchemaToLanceNamespace(schemaName);
        CreateNamespaceRequest request = new CreateNamespaceRequest();
        request.setId(namespaceId);

        if (properties != null && !properties.isEmpty()) {
            Map<String, String> propsMap = new HashMap<>();
            for (Map.Entry<String, Object> entry : properties.entrySet()) {
                if (entry.getValue() != null) {
                    propsMap.put(entry.getKey(), entry.getValue().toString());
                }
            }
            request.setProperties(propsMap);
        }

        getNamespace().createNamespace(request);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName)
    {
        if (runtime.isSingleLevelNs()) {
            throw new PrestoException(NOT_SUPPORTED, "This connector does not support dropping schemas");
        }

        List<String> namespaceId = runtime.trinoSchemaToLanceNamespace(schemaName);
        DropNamespaceRequest request = new DropNamespaceRequest();
        request.setId(namespaceId);
        request.setBehavior("Restrict");
        getNamespace().dropNamespace(request);
    }

    // ===== Table Operations =====

    @Override
    public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName name)
    {
        String tablePath = getTablePath(session, name);
        if (tablePath != null) {
            List<String> tableId = runtime.getTableId(name.getSchemaName(), name.getTableName());
            Map<String, String> storageOptions = getStorageOptionsForTable(tableId);
            String userIdentity = session.getUser();
            Long datasetVersion = runtime.getLatestVersion(userIdentity, tablePath, storageOptions);
            return new LanceTableHandle(name.getSchemaName(), name.getTableName(), tablePath, tableId, storageOptions, datasetVersion);
        }
        return null;
    }

    @Override
    public List<ConnectorTableLayoutResult> getTableLayouts(
            ConnectorSession session,
            ConnectorTableHandle table,
            Constraint<ColumnHandle> constraint,
            Optional<Set<ColumnHandle>> desiredColumns)
    {
        LanceTableHandle tableHandle = (LanceTableHandle) table;
        ConnectorTableLayout layout = new ConnectorTableLayout(new LanceTableLayoutHandle(tableHandle));
        return ImmutableList.of(new ConnectorTableLayoutResult(layout, constraint.getSummary()));
    }

    @Override
    public ConnectorTableLayout getTableLayout(ConnectorSession session, ConnectorTableLayoutHandle handle)
    {
        return new ConnectorTableLayout(handle);
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) table;
        Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
        String userIdentity = session.getUser();
        List<ColumnMetadata> columns = runtime.getColumnMetadata(
                userIdentity, lanceTableHandle.getTablePath(), lanceTableHandle.getDatasetVersion(), storageOptions);
        return new ConnectorTableMetadata(lanceTableHandle.getSchemaTableName(), columns);
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
        String userIdentity = session.getUser();
        return runtime.getColumnHandles(
                userIdentity, lanceTableHandle.getTablePath(), lanceTableHandle.getDatasetVersion(), storageOptions);
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        return ((LanceColumnHandle) columnHandle).getColumnMetadata();
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> columns = ImmutableMap.builder();
        for (SchemaTableName tableName : listTables(session, Optional.ofNullable(prefix.getSchemaName()))) {
            try {
                ConnectorTableHandle tableHandle = getTableHandle(session, tableName);
                if (tableHandle != null) {
                    ConnectorTableMetadata metadata = getTableMetadata(session, tableHandle);
                    columns.put(tableName, metadata.getColumns());
                }
            }
            catch (Exception e) {
                log.debug("Failed to get columns for table %s: %s", tableName, e.getMessage());
            }
        }
        return columns.build();
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        List<String> schemas;
        if (schemaName.isPresent()) {
            schemas = List.of(schemaName.get());
        }
        else {
            schemas = listSchemaNames(session);
        }

        ImmutableList.Builder<SchemaTableName> tables = ImmutableList.builder();
        for (String schema : schemas) {
            try {
                List<String> namespaceId = runtime.trinoSchemaToLanceNamespace(schema);
                ListTablesRequest request = new ListTablesRequest();
                request.setId(namespaceId);
                ListTablesResponse response = getNamespace().listTables(request);
                Set<String> tableNames = response.getTables();
                if (tableNames != null) {
                    for (String tableName : tableNames) {
                        tables.add(new SchemaTableName(schema, tableName));
                    }
                }
            }
            catch (Exception e) {
                log.debug("Failed to list tables for schema %s: %s", schema, e.getMessage());
            }
        }
        return tables.build();
    }

    // ===== DROP TABLE =====

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        List<String> tableId = lanceTableHandle.getTableId();
        String tablePath = lanceTableHandle.getTablePath();

        DropTableRequest dropRequest = new DropTableRequest().id(tableId);
        getNamespace().dropTable(dropRequest);

        String userIdentity = session.getUser();
        runtime.invalidate(userIdentity, tablePath);
    }

    // ===== CREATE TABLE =====

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, boolean ignoreExisting)
    {
        SchemaTableName tableName = tableMetadata.getTable();

        if (!schemaExists(tableName.getSchemaName())) {
            throw new PrestoException(NOT_SUPPORTED, "Schema " + tableName.getSchemaName() + " not found");
        }

        List<String> tableId = runtime.getTableId(tableName.getSchemaName(), tableName.getTableName());
        String existingPath = getTablePath(session, tableName);

        if (existingPath != null) {
            if (ignoreExisting) {
                return;
            }
            throw new PrestoException(ALREADY_EXISTS, "Table already exists: " + tableName);
        }

        DeclareTableRequest declareTableRequest = new DeclareTableRequest().id(tableId);
        DeclareTableResponse createResponse = getNamespace().declareTable(declareTableRequest);
        String tablePath = createResponse.getLocation();

        Map<String, String> storageOptions = getStorageOptionsForTable(tableId);
        Schema arrowSchema = LancePageToArrowConverter.toArrowSchema(tableMetadata.getColumns());

        createEmptyDataset(tablePath, arrowSchema, storageOptions);
    }

    @Override
    public ConnectorOutputTableHandle beginCreateTable(
            ConnectorSession session,
            ConnectorTableMetadata tableMetadata,
            Optional<ConnectorNewTableLayout> layout)
    {
        SchemaTableName tableName = tableMetadata.getTable();

        if (!schemaExists(tableName.getSchemaName())) {
            throw new PrestoException(NOT_SUPPORTED, "Schema " + tableName.getSchemaName() + " not found");
        }

        List<String> tableId = runtime.getTableId(tableName.getSchemaName(), tableName.getTableName());
        String existingPath = getTablePath(session, tableName);

        if (existingPath != null) {
            throw new PrestoException(ALREADY_EXISTS, "Table already exists: " + tableName);
        }

        DeclareTableRequest declareRequest = new DeclareTableRequest();
        tableId.forEach(declareRequest::addIdItem);
        DeclareTableResponse declareResponse = getNamespace().declareTable(declareRequest);
        String tablePath = declareResponse.getLocation();

        Map<String, String> storageOptions = declareResponse.getStorageOptions();
        if (storageOptions == null || storageOptions.isEmpty()) {
            storageOptions = runtime.getNamespaceStorageOptions();
        }

        List<LanceColumnHandle> columns = tableMetadata.getColumns().stream()
                .map(col -> new LanceColumnHandle(col.getName(), col.getType(), col.isNullable(), -1))
                .collect(toImmutableList());

        Schema arrowSchema = LancePageToArrowConverter.toArrowSchema(tableMetadata.getColumns());
        String schemaJson = arrowSchema.toJson();

        return new LanceWritableTableHandle(
                tableName,
                tablePath,
                schemaJson,
                columns,
                tableId,
                storageOptions,
                true,
                null);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishCreateTable(
            ConnectorSession session,
            ConnectorOutputTableHandle tableHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        LanceWritableTableHandle handle = (LanceWritableTableHandle) tableHandle;
        Schema arrowSchema;
        try {
            arrowSchema = Schema.fromJSON(handle.getSchemaJson());
        }
        catch (IOException e) {
            throw new PrestoException(GENERIC_INTERNAL_ERROR, "Failed to parse Arrow schema", e);
        }

        Map<String, String> storageOptions = handle.getStorageOptions();
        List<String> allFragmentsJson = collectFragmentsFromSlices(fragments);
        createDatasetWithFragments(handle.getTablePath(), allFragmentsJson, arrowSchema, storageOptions);

        String userIdentity = session.getUser();
        runtime.invalidate(userIdentity, handle.getTablePath());
        return Optional.empty();
    }

    // ===== INSERT =====

    @Override
    public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        SchemaTableName tableName = new SchemaTableName(table.getSchemaName(), table.getTableName());

        String tablePath = table.getTablePath();
        List<String> tableId = table.getTableId();

        Map<String, String> storageOptions = getStorageOptionsForTable(tableId);
        String userIdentity = session.getUser();
        Schema arrowSchema = runtime.getSchema(userIdentity, tablePath, null, storageOptions);
        String schemaJson = arrowSchema.toJson();

        List<LanceColumnHandle> lanceColumns = runtime.getColumnHandleList(userIdentity, tablePath, null, storageOptions);

        String transactionId = UUID.randomUUID().toString();
        Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions);
        transactionDatasets.put(transactionId, dataset);

        String fileFormatVersion = dataset.getLanceFileFormatVersion();

        return new LanceWritableTableHandle(
                tableName,
                tablePath,
                schemaJson,
                lanceColumns,
                tableId,
                storageOptions,
                false,
                transactionId);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        LanceWritableTableHandle handle = (LanceWritableTableHandle) insertHandle;
        String transactionId = handle.getTransactionId();

        Dataset dataset = transactionDatasets.remove(transactionId);
        if (dataset == null) {
            throw new PrestoException(GENERIC_INTERNAL_ERROR, "No dataset found for transaction: " + transactionId);
        }

        try {
            if (fragments.isEmpty()) {
                return Optional.empty();
            }

            List<String> allFragmentsJson = collectFragmentsFromSlices(fragments);
            Map<String, String> storageOptions = handle.getStorageOptions();
            commitAppend(dataset, allFragmentsJson, storageOptions);

            String userIdentity = session.getUser();
            runtime.invalidate(userIdentity, handle.getTablePath());
            return Optional.empty();
        }
        finally {
            dataset.close();
        }
    }

    // ===== Helper Methods =====

    private LanceNamespace getNamespace()
    {
        return runtime.getNamespace();
    }

    private boolean schemaExists(String schema)
    {
        if (runtime.isSingleLevelNs() && LanceRuntime.DEFAULT_SCHEMA.equals(schema)) {
            return true;
        }
        if (runtime.isSingleLevelNs()) {
            return false;
        }

        try {
            NamespaceExistsRequest request = new NamespaceExistsRequest();
            request.setId(runtime.trinoSchemaToLanceNamespace(schema));
            getNamespace().namespaceExists(request);
            return true;
        }
        catch (Exception e) {
            return false;
        }
    }

    private String getTablePath(ConnectorSession session, SchemaTableName schemaTableName)
    {
        if (runtime.isSingleLevelNs() && !LanceRuntime.DEFAULT_SCHEMA.equals(schemaTableName.getSchemaName())) {
            return null;
        }

        try {
            List<String> tableId = runtime.getTableId(schemaTableName.getSchemaName(), schemaTableName.getTableName());
            DescribeTableRequest request = new DescribeTableRequest().id(tableId);
            DescribeTableResponse response = getNamespace().describeTable(request);
            return response.getLocation();
        }
        catch (Exception e) {
            return null;
        }
    }

    private Map<String, String> getStorageOptionsForTable(List<String> tableId)
    {
        try {
            DescribeTableRequest request = new DescribeTableRequest().id(tableId);
            DescribeTableResponse response = getNamespace().describeTable(request);
            Map<String, String> storageOptions = response.getStorageOptions();
            if (storageOptions != null && !storageOptions.isEmpty()) {
                return storageOptions;
            }
        }
        catch (Exception e) {
            // Fall through
        }

        Map<String, String> nsOptions = runtime.getNamespaceStorageOptions();
        if (!nsOptions.isEmpty()) {
            return nsOptions;
        }

        return new HashMap<>();
    }

    private Map<String, String> getEffectiveStorageOptions(LanceTableHandle handle)
    {
        if (!handle.getStorageOptions().isEmpty() && !handle.isStorageOptionsExpired()) {
            return handle.getStorageOptions();
        }
        return getStorageOptionsForTable(handle.getTableId());
    }

    private List<String> collectFragmentsFromSlices(Collection<Slice> fragments)
    {
        List<String> allFragmentsJson = new ArrayList<>();
        for (Slice slice : fragments) {
            LanceCommitTaskData commitData = commitTaskDataCodec.fromJson(slice.getBytes());
            allFragmentsJson.addAll(commitData.getFragmentsJson());
        }
        return allFragmentsJson;
    }

    private void createEmptyDataset(String datasetUri, Schema schema, Map<String, String> storageOptions)
    {
        Overwrite operation = Overwrite.builder().fragments(List.of()).schema(schema).build();
        try (Transaction txn = new Transaction.Builder().operation(operation).build();
                Dataset committed = new CommitBuilder(datasetUri, runtime.getAllocator())
                        .writeParams(storageOptions)
                        .execute(txn)) {
            // auto-close
        }
    }

    private void commitAppend(Dataset dataset, List<String> serializedFragments, Map<String, String> storageOptions)
    {
        List<FragmentMetadata> fragments = deserializeFragments(serializedFragments);
        SourcedTransaction.Builder transactionBuilder = dataset
                .newTransactionBuilder()
                .operation(Append.builder().fragments(fragments).build());
        if (storageOptions != null && !storageOptions.isEmpty()) {
            transactionBuilder.transactionProperties(storageOptions);
        }
        try (SourcedTransaction transaction = transactionBuilder.build()) {
            transaction.commit().close();
        }
    }

    private void createDatasetWithFragments(String datasetUri, List<String> serializedFragments, Schema schema, Map<String, String> storageOptions)
    {
        List<FragmentMetadata> fragments = deserializeFragments(serializedFragments);
        Overwrite operation = Overwrite.builder().fragments(fragments).schema(schema).build();
        try (Transaction txn = new Transaction.Builder().operation(operation).build();
                Dataset committed = new CommitBuilder(datasetUri, runtime.getAllocator())
                        .writeParams(storageOptions)
                        .execute(txn)) {
            // auto-close
        }
    }

    public static List<String> serializeFragments(List<FragmentMetadata> fragments)
    {
        List<String> result = new ArrayList<>();
        for (FragmentMetadata fragment : fragments) {
            result.add(serializeFragment(fragment));
        }
        return result;
    }

    public static String serializeFragment(FragmentMetadata fragment)
    {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(baos);
            oos.writeObject(fragment);
            oos.close();
            return Base64.getEncoder().encodeToString(baos.toByteArray());
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to serialize FragmentMetadata", e);
        }
    }

    public static List<FragmentMetadata> deserializeFragments(List<String> serializedFragments)
    {
        List<FragmentMetadata> result = new ArrayList<>();
        for (String serialized : serializedFragments) {
            result.add(deserializeFragment(serialized));
        }
        return result;
    }

    public static FragmentMetadata deserializeFragment(String serialized)
    {
        try {
            byte[] bytes = Base64.getDecoder().decode(serialized);
            ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
            ObjectInputStream ois = new ObjectInputStream(bais);
            return (FragmentMetadata) ois.readObject();
        }
        catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Failed to deserialize FragmentMetadata", e);
        }
    }
}
