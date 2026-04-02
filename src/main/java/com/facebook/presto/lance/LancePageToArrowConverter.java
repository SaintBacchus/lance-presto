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

import com.facebook.presto.common.block.Block;
import com.facebook.presto.common.type.ArrayType;
import com.facebook.presto.common.type.DateType;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TimestampWithTimeZoneType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.VarbinaryType;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.PrestoException;
import io.airlift.slice.Slice;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.util.ArrayList;
import java.util.List;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.String.format;

public final class LancePageToArrowConverter
{
    private LancePageToArrowConverter() {}

    public static ArrowType toArrowType(Type prestoType)
    {
        if (prestoType.equals(BOOLEAN)) {
            return ArrowType.Bool.INSTANCE;
        }
        else if (prestoType.equals(INTEGER)) {
            return new ArrowType.Int(32, true);
        }
        else if (prestoType.equals(BIGINT)) {
            return new ArrowType.Int(64, true);
        }
        else if (prestoType.equals(REAL)) {
            return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        }
        else if (prestoType.equals(DOUBLE)) {
            return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        }
        else if (prestoType instanceof VarcharType) {
            return ArrowType.Utf8.INSTANCE;
        }
        else if (prestoType instanceof VarbinaryType) {
            return ArrowType.Binary.INSTANCE;
        }
        else if (prestoType instanceof DateType) {
            return new ArrowType.Date(DateUnit.DAY);
        }
        else if (prestoType instanceof TimestampWithTimeZoneType) {
            return new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
        }
        else if (prestoType instanceof TimestampType) {
            return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
        }
        else if (prestoType instanceof ArrayType) {
            return ArrowType.List.INSTANCE;
        }
        throw new PrestoException(NOT_SUPPORTED, format("Unsupported Presto type for Arrow conversion: %s", prestoType));
    }

    public static Schema toArrowSchema(List<ColumnMetadata> columns)
    {
        List<Field> fields = new ArrayList<>();
        for (ColumnMetadata column : columns) {
            fields.add(toArrowField(column.getName(), column.getType(), true));
        }
        return new Schema(fields);
    }

    public static Field toArrowField(String name, Type prestoType, boolean nullable)
    {
        if (prestoType instanceof ArrayType arrayType) {
            Type elementType = arrayType.getElementType();
            Field elementField = toArrowField("item", elementType, true);
            ArrowType arrowType = toArrowType(prestoType);
            FieldType fieldType = new FieldType(nullable, arrowType, null);
            return new Field(name, fieldType, List.of(elementField));
        }
        else {
            ArrowType arrowType = toArrowType(prestoType);
            FieldType fieldType = new FieldType(nullable, arrowType, null);
            return new Field(name, fieldType, null);
        }
    }

    public static void writeBlockToVectorAtOffset(Block block, FieldVector vector, Type type, int rowCount, int offset)
    {
        if (type.equals(BOOLEAN)) {
            BitVector bitVector = (BitVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    bitVector.setNull(offset + i);
                }
                else {
                    bitVector.setSafe(offset + i, BOOLEAN.getBoolean(block, i) ? 1 : 0);
                }
            }
            bitVector.setValueCount(offset + rowCount);
        }
        else if (type.equals(INTEGER)) {
            IntVector intVector = (IntVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    intVector.setNull(offset + i);
                }
                else {
                    intVector.setSafe(offset + i, (int) INTEGER.getLong(block, i));
                }
            }
            intVector.setValueCount(offset + rowCount);
        }
        else if (type.equals(BIGINT)) {
            BigIntVector bigIntVector = (BigIntVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    bigIntVector.setNull(offset + i);
                }
                else {
                    bigIntVector.setSafe(offset + i, BIGINT.getLong(block, i));
                }
            }
            bigIntVector.setValueCount(offset + rowCount);
        }
        else if (type.equals(REAL)) {
            Float4Vector floatVector = (Float4Vector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    floatVector.setNull(offset + i);
                }
                else {
                    int intBits = (int) REAL.getLong(block, i);
                    floatVector.setSafe(offset + i, Float.intBitsToFloat(intBits));
                }
            }
            floatVector.setValueCount(offset + rowCount);
        }
        else if (type.equals(DOUBLE)) {
            Float8Vector doubleVector = (Float8Vector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    doubleVector.setNull(offset + i);
                }
                else {
                    doubleVector.setSafe(offset + i, DOUBLE.getDouble(block, i));
                }
            }
            doubleVector.setValueCount(offset + rowCount);
        }
        else if (type instanceof VarcharType) {
            VarCharVector varCharVector = (VarCharVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    varCharVector.setNull(offset + i);
                }
                else {
                    Slice slice = VARCHAR.getSlice(block, i);
                    varCharVector.setSafe(offset + i, slice.getBytes());
                }
            }
            varCharVector.setValueCount(offset + rowCount);
        }
        else if (type instanceof VarbinaryType) {
            VarBinaryVector varBinaryVector = (VarBinaryVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    varBinaryVector.setNull(offset + i);
                }
                else {
                    Slice slice = VARBINARY.getSlice(block, i);
                    varBinaryVector.setSafe(offset + i, slice.getBytes());
                }
            }
            varBinaryVector.setValueCount(offset + rowCount);
        }
        else if (type instanceof DateType) {
            DateDayVector dateDayVector = (DateDayVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    dateDayVector.setNull(offset + i);
                }
                else {
                    dateDayVector.setSafe(offset + i, (int) type.getLong(block, i));
                }
            }
            dateDayVector.setValueCount(offset + rowCount);
        }
        else if (type instanceof TimestampType) {
            TimeStampMicroVector tsVector = (TimeStampMicroVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    tsVector.setNull(offset + i);
                }
                else {
                    long millis = type.getLong(block, i);
                    tsVector.setSafe(offset + i, millis * 1000);
                }
            }
            tsVector.setValueCount(offset + rowCount);
        }
        else if (type instanceof TimestampWithTimeZoneType) {
            TimeStampMicroTZVector tstzVector = (TimeStampMicroTZVector) vector;
            for (int i = 0; i < rowCount; i++) {
                if (block.isNull(i)) {
                    tstzVector.setNull(offset + i);
                }
                else {
                    long millis = type.getLong(block, i);
                    tstzVector.setSafe(offset + i, millis * 1000);
                }
            }
            tstzVector.setValueCount(offset + rowCount);
        }
        else {
            throw new PrestoException(NOT_SUPPORTED, format("Unsupported type for writing to Arrow: %s", type));
        }
    }
}
