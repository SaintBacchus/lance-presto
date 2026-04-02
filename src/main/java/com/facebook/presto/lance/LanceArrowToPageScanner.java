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

import com.facebook.presto.common.PageBuilder;
import com.facebook.presto.common.block.ArrayBlockBuilder;
import com.facebook.presto.common.block.BlockBuilder;
import com.facebook.presto.common.type.ArrayType;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TimestampWithTimeZoneType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.VarbinaryType;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.spi.PrestoException;
import io.airlift.slice.Slice;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarBinaryVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.util.TransferPair;
import org.lance.ipc.LanceScanner;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.Consumer;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.DateType.DATE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.wrappedBuffer;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.apache.arrow.vector.complex.BaseRepeatedValueVector.OFFSET_WIDTH;

public class LanceArrowToPageScanner
        implements AutoCloseable
{
    private final BufferAllocator allocator;
    private final List<Type> columnTypes;
    private final List<String> columnNames;
    private final ScannerFactory scannerFactory;

    private final LanceScanner lanceScanner;
    private final ArrowReader arrowReader;
    private final VectorSchemaRoot vectorSchemaRoot;
    private long lastBatchBytes;

    public LanceArrowToPageScanner(
            BufferAllocator allocator,
            String path,
            List<LanceColumnHandle> columns,
            ScannerFactory scannerFactory,
            Map<String, String> storageOptions,
            OptionalLong limit,
            String userIdentity,
            Long datasetVersion)
    {
        this.allocator = requireNonNull(allocator, "allocator is null");
        requireNonNull(columns, "columns is null");
        this.columnTypes = columns.stream().map(LanceColumnHandle::getPrestoType).collect(toImmutableList());
        this.columnNames = columns.stream().map(LanceColumnHandle::getName).collect(toImmutableList());
        this.scannerFactory = scannerFactory;

        List<String> projectionColumns = columns.stream().map(LanceColumnHandle::getName).collect(toImmutableList());

        lanceScanner = scannerFactory.open(path, allocator, projectionColumns, storageOptions, limit, userIdentity, datasetVersion);
        this.arrowReader = lanceScanner.scanBatches();
        try {
            this.vectorSchemaRoot = arrowReader.getVectorSchemaRoot();
        }
        catch (IOException e) {
            throw new RuntimeException("Unable to get vector schema root", e);
        }
    }

    public boolean read()
    {
        try {
            boolean hasNext = arrowReader.loadNextBatch();
            if (hasNext) {
                lastBatchBytes = 0;
                for (FieldVector vector : vectorSchemaRoot.getFieldVectors()) {
                    lastBatchBytes += getVectorBytes(vector);
                }
            }
            else {
                lastBatchBytes = 0;
            }
            return hasNext;
        }
        catch (IOException e) {
            throw new RuntimeException("Error loading next batch!", e);
        }
    }

    public long getLastBatchBytes()
    {
        return lastBatchBytes;
    }

    private long getVectorBytes(FieldVector vector)
    {
        long bytes = 0;
        for (var buffer : vector.getBuffers(false)) {
            bytes += buffer.capacity();
        }
        if (vector instanceof ListVector listVector) {
            bytes += getVectorBytes(listVector.getDataVector());
        }
        else if (vector instanceof FixedSizeListVector fslVector) {
            bytes += getVectorBytes(fslVector.getDataVector());
        }
        return bytes;
    }

    public void convert(PageBuilder pageBuilder)
    {
        int rowCount = vectorSchemaRoot.getRowCount();
        pageBuilder.declarePositions(rowCount);

        for (int column = 0; column < columnTypes.size(); column++) {
            String colName = columnNames.get(column);
            FieldVector fieldVector = vectorSchemaRoot.getVector(colName);
            convertType(pageBuilder.getBlockBuilder(column), columnTypes.get(column), fieldVector, 0, fieldVector.getValueCount());
        }
        vectorSchemaRoot.clear();
    }

    private void convertType(BlockBuilder output, Type type, FieldVector vector, int offset, int length)
    {
        Class<?> javaType = type.getJavaType();
        try {
            if (javaType == boolean.class) {
                writeVectorValues(output, vector,
                        index -> type.writeBoolean(output, ((BitVector) vector).get(index) == 1), offset, length);
            }
            else if (javaType == long.class) {
                convertLongType(output, type, vector, offset, length);
            }
            else if (javaType == double.class) {
                writeVectorValues(output, vector,
                        index -> type.writeDouble(output, ((Float8Vector) vector).get(index)), offset, length);
            }
            else if (javaType == Slice.class) {
                writeVectorValues(output, vector,
                        index -> writeSlice(output, type, vector, index), offset, length);
            }
            else if (type instanceof ArrayType arrayType) {
                if (vector instanceof FixedSizeListVector) {
                    writeVectorValues(output, vector,
                            index -> writeFixedSizeArrayBlock(output, arrayType, vector, index), offset, length);
                }
                else {
                    writeVectorValues(output, vector,
                            index -> writeArrayBlock(output, arrayType, vector, index), offset, length);
                }
            }
            else {
                throw new PrestoException(GENERIC_INTERNAL_ERROR,
                        format("Unhandled type for %s: %s", javaType.getSimpleName(), type));
            }
        }
        catch (ClassCastException ex) {
            throw new PrestoException(GENERIC_INTERNAL_ERROR,
                    format("Unhandled type for %s: %s", javaType.getSimpleName(), type), ex);
        }
    }

    private void convertLongType(BlockBuilder output, Type type, FieldVector vector, int offset, int length)
    {
        if (type.equals(BIGINT)) {
            if (vector instanceof UInt8Vector uint8Vector) {
                writeVectorValues(output, vector,
                        index -> type.writeLong(output, uint8Vector.get(index)), offset, length);
            }
            else {
                writeVectorValues(output, vector,
                        index -> type.writeLong(output, ((BigIntVector) vector).get(index)), offset, length);
            }
        }
        else if (type.equals(INTEGER)) {
            writeVectorValues(output, vector,
                    index -> type.writeLong(output, ((IntVector) vector).get(index)), offset, length);
        }
        else if (type.equals(DATE)) {
            writeVectorValues(output, vector,
                    index -> type.writeLong(output, ((DateDayVector) vector).get(index)), offset, length);
        }
        else if (type.equals(REAL)) {
            writeVectorValues(output, vector,
                    index -> type.writeLong(output, Float.floatToIntBits(((Float4Vector) vector).get(index))), offset, length);
        }
        else if (type instanceof TimestampWithTimeZoneType) {
            if (vector instanceof TimeStampMicroTZVector tsVector) {
                writeVectorValues(output, vector, index -> {
                    long micros = tsVector.get(index);
                    long millis = micros / 1000;
                    // Presto packs timestamp with timezone as millis
                    type.writeLong(output, millis);
                }, offset, length);
            }
            else if (vector instanceof TimeStampMicroVector tsVector) {
                writeVectorValues(output, vector, index -> {
                    long micros = tsVector.get(index);
                    long millis = micros / 1000;
                    type.writeLong(output, millis);
                }, offset, length);
            }
        }
        else if (type instanceof TimestampType) {
            if (vector instanceof TimeStampMicroVector tsVector) {
                writeVectorValues(output, vector,
                        index -> type.writeLong(output, tsVector.get(index) / 1000), offset, length);
            }
            else if (vector instanceof TimeStampMicroTZVector tsVector) {
                writeVectorValues(output, vector,
                        index -> type.writeLong(output, tsVector.get(index) / 1000), offset, length);
            }
        }
        else {
            throw new PrestoException(GENERIC_INTERNAL_ERROR,
                    format("Unhandled long type: %s", type));
        }
    }

    private void writeVectorValues(BlockBuilder output, FieldVector vector, Consumer<Integer> consumer, int offset, int length)
    {
        for (int i = offset; i < offset + length; i++) {
            if (vector.isNull(i)) {
                output.appendNull();
            }
            else {
                consumer.accept(i);
            }
        }
    }

    private void writeSlice(BlockBuilder output, Type type, FieldVector vector, int index)
    {
        if (type instanceof VarcharType) {
            if (vector instanceof LargeVarCharVector largeVarCharVector) {
                byte[] slice = largeVarCharVector.get(index);
                type.writeSlice(output, wrappedBuffer(slice));
            }
            else {
                byte[] slice = ((VarCharVector) vector).get(index);
                type.writeSlice(output, wrappedBuffer(slice));
            }
        }
        else if (type instanceof VarbinaryType) {
            if (vector instanceof VarBinaryVector varBinaryVector) {
                byte[] slice = varBinaryVector.get(index);
                type.writeSlice(output, wrappedBuffer(slice));
            }
            else if (vector instanceof LargeVarBinaryVector largeVarBinaryVector) {
                byte[] slice = largeVarBinaryVector.get(index);
                type.writeSlice(output, wrappedBuffer(slice));
            }
        }
        else {
            throw new PrestoException(GENERIC_INTERNAL_ERROR, "Unhandled type for Slice: " + type);
        }
    }

    private void writeArrayBlock(BlockBuilder output, ArrayType arrayType, FieldVector vector, int index)
    {
        Type elementType = arrayType.getElementType();
        BlockBuilder arrayBuilder = output.beginBlockEntry();

        ArrowBuf offsetBuffer = vector.getOffsetBuffer();
        int start = offsetBuffer.getInt((long) index * OFFSET_WIDTH);
        int end = offsetBuffer.getInt((long) (index + 1) * OFFSET_WIDTH);

        FieldVector innerVector = ((ListVector) vector).getDataVector();
        TransferPair transferPair = innerVector.getTransferPair(allocator);
        transferPair.splitAndTransfer(start, end - start);
        try (FieldVector sliced = (FieldVector) transferPair.getTo()) {
            convertType(arrayBuilder, elementType, sliced, 0, sliced.getValueCount());
        }
        output.closeEntry();
    }

    private void writeFixedSizeArrayBlock(BlockBuilder output, ArrayType arrayType, FieldVector vector, int index)
    {
        Type elementType = arrayType.getElementType();
        FixedSizeListVector fslVector = (FixedSizeListVector) vector;
        int listSize = fslVector.getListSize();

        BlockBuilder arrayBuilder = output.beginBlockEntry();
        FieldVector innerVector = fslVector.getDataVector();
        int start = index * listSize;

        TransferPair transferPair = innerVector.getTransferPair(allocator);
        transferPair.splitAndTransfer(start, listSize);
        try (FieldVector sliced = (FieldVector) transferPair.getTo()) {
            convertType(arrayBuilder, elementType, sliced, 0, sliced.getValueCount());
        }
        output.closeEntry();
    }

    @Override
    public void close()
    {
        vectorSchemaRoot.close();
        try {
            arrowReader.close();
        }
        catch (IOException ioe) {
            // ignore
        }
        scannerFactory.close();
    }
}
