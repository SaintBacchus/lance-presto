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

import com.facebook.airlift.log.Logger;
import com.facebook.presto.common.type.BigintType;
import com.facebook.presto.common.type.BooleanType;
import com.facebook.presto.common.type.DateType;
import com.facebook.presto.common.type.DoubleType;
import com.facebook.presto.common.type.IntegerType;
import com.facebook.presto.common.type.RealType;
import com.facebook.presto.common.type.SmallintType;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TinyintType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.VarbinaryType;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.spi.RecordCursor;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.lance.Dataset;
import org.lance.Session;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Reads rows from a Lance dataset split using the Lance Java SDK.
 *
 * <p>Data is read as Apache Arrow record batches and converted to Presto's row cursor API.
 * Each call to {@link #advanceNextPosition()} moves to the next row within the current batch,
 * automatically loading the next batch when needed.
 */
public class LanceRecordCursor
        implements RecordCursor
{
    private static final Logger log = Logger.get(LanceRecordCursor.class);

    private final LanceSplit split;
    private final List<LanceColumnHandle> columnHandles;
    private final LanceClient lanceClient;
    private final LanceConfig config;

    private LanceScanner scanner;
    private Session session;
    private Dataset dataset;

    private List<VectorSchemaRoot> batches;
    private int batchIndex;
    private int rowIndex;
    private VectorSchemaRoot currentBatch;
    private boolean initialized;
    private boolean closed;

    private long completedBytes;
    private long readTimeNanos;

    public LanceRecordCursor(
            LanceSplit split,
            List<LanceColumnHandle> columnHandles,
            LanceClient lanceClient,
            LanceConfig config)
    {
        this.split = requireNonNull(split, "split is null");
        this.columnHandles = ImmutableList.copyOf(requireNonNull(columnHandles, "columnHandles is null"));
        this.lanceClient = requireNonNull(lanceClient, "lanceClient is null");
        this.config = requireNonNull(config, "config is null");
        this.batches = new ArrayList<>();
        this.batchIndex = -1;
        this.rowIndex = -1;
        this.initialized = false;
        this.closed = false;
    }

    private void initialize()
    {
        if (initialized) {
            return;
        }
        initialized = true;

        String datasetUri = split.getDatasetUri();
        if (datasetUri == null || datasetUri.isEmpty()) {
            return;
        }

        try {
            Map<String, String> storageOptions = Collections.emptyMap();
            session = Session.create(lanceClient.getAllocator(), storageOptions);
            dataset = session.openDataset(datasetUri, storageOptions);

            // Build column projection list
            List<String> projectedColumns = new ArrayList<>();
            for (LanceColumnHandle handle : columnHandles) {
                projectedColumns.add(handle.getColumnName());
            }

            // Build scan options
            ScanOptions.Builder scanOpts = ScanOptions.builder()
                    .batchSize(config.getReadBatchSize());

            if (!projectedColumns.isEmpty()) {
                scanOpts = scanOpts.columns(projectedColumns);
            }

            // Apply fragment filter if fragments are specified
            List<Integer> fragmentIds = split.getFragmentIds();
            if (!fragmentIds.isEmpty()) {
                scanOpts = scanOpts.fragmentIds(fragmentIds);
            }

            long startNanos = System.nanoTime();
            scanner = dataset.newScan(scanOpts.build());

            // Read all batches upfront
            // In a production implementation, this would use streaming/async reading
            for (VectorSchemaRoot batch : scanner) {
                batches.add(batch);
            }
            readTimeNanos += System.nanoTime() - startNanos;
        }
        catch (Exception e) {
            log.warn(e, "Failed to initialize Lance cursor for dataset %s", datasetUri);
            // Leave batches empty - cursor will return no rows
        }
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public Type getType(int field)
    {
        checkArgument(field >= 0 && field < columnHandles.size(), "Invalid field index: %s", field);
        return columnHandles.get(field).getColumnType();
    }

    @Override
    public boolean advanceNextPosition()
    {
        if (closed) {
            return false;
        }
        initialize();

        // Advance within the current batch
        if (currentBatch != null && rowIndex + 1 < currentBatch.getRowCount()) {
            rowIndex++;
            return true;
        }

        // Move to the next batch
        batchIndex++;
        if (batchIndex >= batches.size()) {
            return false;
        }

        currentBatch = batches.get(batchIndex);
        rowIndex = 0;
        return currentBatch.getRowCount() > 0;
    }

    @Override
    public boolean getBoolean(int field)
    {
        checkFieldType(field, BooleanType.BOOLEAN);
        FieldVector vector = getVector(field);
        if (vector instanceof BitVector) {
            return ((BitVector) vector).get(rowIndex) == 1;
        }
        throw new UnsupportedOperationException("Cannot read boolean from " + vector.getClass());
    }

    @Override
    public long getLong(int field)
    {
        Type type = getType(field);
        FieldVector vector = getVector(field);

        if (type instanceof BigintType) {
            if (vector instanceof BigIntVector) {
                return ((BigIntVector) vector).get(rowIndex);
            }
        }
        else if (type instanceof IntegerType) {
            if (vector instanceof IntVector) {
                return ((IntVector) vector).get(rowIndex);
            }
        }
        else if (type instanceof SmallintType) {
            if (vector instanceof SmallIntVector) {
                return ((SmallIntVector) vector).get(rowIndex);
            }
        }
        else if (type instanceof TinyintType) {
            if (vector instanceof TinyIntVector) {
                return ((TinyIntVector) vector).get(rowIndex);
            }
        }
        else if (type instanceof DateType) {
            if (vector instanceof DateDayVector) {
                return ((DateDayVector) vector).get(rowIndex);
            }
        }
        else if (type instanceof TimestampType) {
            if (vector instanceof TimeStampMicroVector) {
                return ((TimeStampMicroVector) vector).get(rowIndex);
            }
            if (vector instanceof TimeStampMilliVector) {
                // Convert millis to micros
                return ((TimeStampMilliVector) vector).get(rowIndex) * 1000L;
            }
        }
        else if (type instanceof RealType) {
            if (vector instanceof Float4Vector) {
                // Presto stores REAL as bits of the float
                return Float.floatToIntBits(((Float4Vector) vector).get(rowIndex));
            }
        }
        throw new UnsupportedOperationException(
                "Cannot read long from type " + type + " with vector " + vector.getClass());
    }

    @Override
    public double getDouble(int field)
    {
        checkFieldType(field, DoubleType.DOUBLE);
        FieldVector vector = getVector(field);
        if (vector instanceof Float8Vector) {
            return ((Float8Vector) vector).get(rowIndex);
        }
        throw new UnsupportedOperationException("Cannot read double from " + vector.getClass());
    }

    @Override
    public Slice getSlice(int field)
    {
        Type type = getType(field);
        FieldVector vector = getVector(field);

        if (type instanceof VarcharType) {
            if (vector instanceof VarCharVector) {
                byte[] bytes = ((VarCharVector) vector).get(rowIndex);
                return bytes != null ? Slices.wrappedBuffer(bytes) : Slices.EMPTY_SLICE;
            }
        }
        else if (type instanceof VarbinaryType) {
            if (vector instanceof VarBinaryVector) {
                byte[] bytes = ((VarBinaryVector) vector).get(rowIndex);
                return bytes != null ? Slices.wrappedBuffer(bytes) : Slices.EMPTY_SLICE;
            }
        }
        throw new UnsupportedOperationException(
                "Cannot read slice from type " + type + " with vector " + vector.getClass());
    }

    @Override
    public Object getObject(int field)
    {
        // Used for complex types like arrays/maps; return the raw vector value for now
        FieldVector vector = getVector(field);
        if (vector instanceof ListVector) {
            return ((ListVector) vector).getObject(rowIndex);
        }
        if (vector instanceof FixedSizeListVector) {
            return ((FixedSizeListVector) vector).getObject(rowIndex);
        }
        throw new UnsupportedOperationException("getObject not supported for field " + field);
    }

    @Override
    public boolean isNull(int field)
    {
        checkArgument(field >= 0 && field < columnHandles.size(), "Invalid field index: %s", field);
        if (currentBatch == null) {
            return true;
        }
        FieldVector vector = getVector(field);
        return vector.isNull(rowIndex);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        for (VectorSchemaRoot batch : batches) {
            try {
                batch.close();
            }
            catch (Exception e) {
                log.warn(e, "Error closing Arrow batch");
            }
        }
        batches.clear();

        if (scanner != null) {
            try {
                scanner.close();
            }
            catch (Exception e) {
                log.warn(e, "Error closing Lance scanner");
            }
        }
        if (dataset != null) {
            try {
                dataset.close();
            }
            catch (Exception e) {
                log.warn(e, "Error closing Lance dataset");
            }
        }
        if (session != null) {
            try {
                session.close();
            }
            catch (Exception e) {
                log.warn(e, "Error closing Lance session");
            }
        }
    }

    // ===== Private helpers =====

    private FieldVector getVector(int field)
    {
        requireNonNull(currentBatch, "currentBatch is null; advanceNextPosition() was not called");
        String columnName = columnHandles.get(field).getColumnName();
        FieldVector vector = currentBatch.getVector(columnName);
        if (vector == null) {
            throw new IllegalArgumentException("Column not found in batch: " + columnName);
        }
        return vector;
    }

    private void checkFieldType(int field, Type expected)
    {
        Type actual = getType(field);
        checkArgument(actual.equals(expected),
                "Expected field %s to be type %s but is %s", field, expected, actual);
    }
}
