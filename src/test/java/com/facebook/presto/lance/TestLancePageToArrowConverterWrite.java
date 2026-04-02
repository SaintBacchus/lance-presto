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
import com.facebook.presto.common.block.BlockBuilder;
import com.facebook.presto.common.type.DateType;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.Type;
import io.airlift.slice.Slices;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLancePageToArrowConverterWrite
{
    private BufferAllocator allocator;

    @BeforeEach
    public void setUp()
    {
        allocator = new RootAllocator();
    }

    @AfterEach
    public void tearDown()
    {
        allocator.close();
    }

    @Test
    public void testWriteBooleanBlock()
    {
        try (BitVector vector = new BitVector("test", allocator)) {
            vector.allocateNew(3);
            Block block = createBooleanBlock(true, false, true);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, BOOLEAN, 3, 0);
            assertThat(vector.get(0)).isEqualTo(1);
            assertThat(vector.get(1)).isEqualTo(0);
            assertThat(vector.get(2)).isEqualTo(1);
            assertThat(vector.getValueCount()).isEqualTo(3);
        }
    }

    @Test
    public void testWriteIntegerBlock()
    {
        try (IntVector vector = new IntVector("test", allocator)) {
            vector.allocateNew(3);
            Block block = createIntBlock(10, 20, 30);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, INTEGER, 3, 0);
            assertThat(vector.get(0)).isEqualTo(10);
            assertThat(vector.get(1)).isEqualTo(20);
            assertThat(vector.get(2)).isEqualTo(30);
        }
    }

    @Test
    public void testWriteBigintBlock()
    {
        try (BigIntVector vector = new BigIntVector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createBigintBlock(100L, 200L);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, BIGINT, 2, 0);
            assertThat(vector.get(0)).isEqualTo(100L);
            assertThat(vector.get(1)).isEqualTo(200L);
        }
    }

    @Test
    public void testWriteRealBlock()
    {
        try (Float4Vector vector = new Float4Vector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createRealBlock(1.5f, 2.5f);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, REAL, 2, 0);
            assertThat(vector.get(0)).isEqualTo(1.5f);
            assertThat(vector.get(1)).isEqualTo(2.5f);
        }
    }

    @Test
    public void testWriteDoubleBlock()
    {
        try (Float8Vector vector = new Float8Vector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createDoubleBlock(3.14, 2.71);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, DOUBLE, 2, 0);
            assertThat(vector.get(0)).isEqualTo(3.14);
            assertThat(vector.get(1)).isEqualTo(2.71);
        }
    }

    @Test
    public void testWriteVarcharBlock()
    {
        try (VarCharVector vector = new VarCharVector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createVarcharBlock("hello", "world");
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, VARCHAR, 2, 0);
            assertThat(new String(vector.get(0))).isEqualTo("hello");
            assertThat(new String(vector.get(1))).isEqualTo("world");
        }
    }

    @Test
    public void testWriteVarbinaryBlock()
    {
        try (VarBinaryVector vector = new VarBinaryVector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createVarbinaryBlock(new byte[] {1, 2, 3}, new byte[] {4, 5});
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, VARBINARY, 2, 0);
            assertThat(vector.get(0)).isEqualTo(new byte[] {1, 2, 3});
            assertThat(vector.get(1)).isEqualTo(new byte[] {4, 5});
        }
    }

    @Test
    public void testWriteDateBlock()
    {
        try (DateDayVector vector = new DateDayVector("test", allocator)) {
            vector.allocateNew(2);
            Block block = createDateBlock(18000, 19000);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, DateType.DATE, 2, 0);
            assertThat(vector.get(0)).isEqualTo(18000);
            assertThat(vector.get(1)).isEqualTo(19000);
        }
    }

    @Test
    public void testWriteTimestampBlock()
    {
        try (TimeStampMicroVector vector = new TimeStampMicroVector("test", allocator)) {
            vector.allocateNew(1);
            Block block = createTimestampBlock(1000L);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, TimestampType.TIMESTAMP, 1, 0);
            assertThat(vector.get(0)).isEqualTo(1000L * 1000);
        }
    }

    @Test
    public void testWriteNullValues()
    {
        try (IntVector vector = new IntVector("test", allocator)) {
            vector.allocateNew(3);
            BlockBuilder builder = INTEGER.createBlockBuilder(null, 3);
            INTEGER.writeLong(builder, 10);
            builder.appendNull();
            INTEGER.writeLong(builder, 30);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, INTEGER, 3, 0);
            assertThat(vector.get(0)).isEqualTo(10);
            assertThat(vector.isNull(1)).isTrue();
            assertThat(vector.get(2)).isEqualTo(30);
        }
    }

    @Test
    public void testWriteBooleanNulls()
    {
        try (BitVector vector = new BitVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = BOOLEAN.createBlockBuilder(null, 2);
            BOOLEAN.writeBoolean(builder, true);
            builder.appendNull();
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, BOOLEAN, 2, 0);
            assertThat(vector.get(0)).isEqualTo(1);
            assertThat(vector.isNull(1)).isTrue();
        }
    }

    @Test
    public void testWriteBigintNulls()
    {
        try (BigIntVector vector = new BigIntVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = BIGINT.createBlockBuilder(null, 2);
            builder.appendNull();
            BIGINT.writeLong(builder, 99L);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, BIGINT, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
            assertThat(vector.get(1)).isEqualTo(99L);
        }
    }

    @Test
    public void testWriteRealNulls()
    {
        try (Float4Vector vector = new Float4Vector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = REAL.createBlockBuilder(null, 2);
            builder.appendNull();
            REAL.writeLong(builder, Float.floatToIntBits(1.0f));
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, REAL, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteDoubleNulls()
    {
        try (Float8Vector vector = new Float8Vector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = DOUBLE.createBlockBuilder(null, 2);
            builder.appendNull();
            DOUBLE.writeDouble(builder, 1.0);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, DOUBLE, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteVarcharNulls()
    {
        try (VarCharVector vector = new VarCharVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = VARCHAR.createBlockBuilder(null, 2);
            builder.appendNull();
            VARCHAR.writeSlice(builder, Slices.utf8Slice("hi"));
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, VARCHAR, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteVarbinaryNulls()
    {
        try (VarBinaryVector vector = new VarBinaryVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = VARBINARY.createBlockBuilder(null, 2);
            builder.appendNull();
            VARBINARY.writeSlice(builder, Slices.wrappedBuffer(new byte[] {1}));
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, VARBINARY, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteDateNulls()
    {
        try (DateDayVector vector = new DateDayVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = DateType.DATE.createBlockBuilder(null, 2);
            builder.appendNull();
            DateType.DATE.writeLong(builder, 18000);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, DateType.DATE, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteTimestampNulls()
    {
        try (TimeStampMicroVector vector = new TimeStampMicroVector("test", allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = TimestampType.TIMESTAMP.createBlockBuilder(null, 2);
            builder.appendNull();
            TimestampType.TIMESTAMP.writeLong(builder, 1000L);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector, TimestampType.TIMESTAMP, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
        }
    }

    @Test
    public void testWriteTimestampWithTimeZone()
    {
        try (org.apache.arrow.vector.TimeStampMicroTZVector vector =
                     new org.apache.arrow.vector.TimeStampMicroTZVector("test",
                             new org.apache.arrow.vector.types.pojo.FieldType(true,
                                     new org.apache.arrow.vector.types.pojo.ArrowType.Timestamp(
                                             org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"), null), allocator)) {
            vector.allocateNew(2);
            BlockBuilder builder = com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE.createBlockBuilder(null, 2);
            builder.appendNull();
            com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE.writeLong(builder, 5000L);
            Block block = builder.build();
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block, vector,
                    com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE, 2, 0);
            assertThat(vector.isNull(0)).isTrue();
            assertThat(vector.get(1)).isEqualTo(5000L * 1000);
        }
    }

    @Test
    public void testWriteWithOffset()
    {
        try (IntVector vector = new IntVector("test", allocator)) {
            vector.allocateNew(5);
            // Write first 2 at offset 0
            Block block1 = createIntBlock(1, 2);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block1, vector, INTEGER, 2, 0);
            // Write next 2 at offset 2
            Block block2 = createIntBlock(3, 4);
            LancePageToArrowConverter.writeBlockToVectorAtOffset(block2, vector, INTEGER, 2, 2);
            assertThat(vector.get(0)).isEqualTo(1);
            assertThat(vector.get(1)).isEqualTo(2);
            assertThat(vector.get(2)).isEqualTo(3);
            assertThat(vector.get(3)).isEqualTo(4);
        }
    }

    @Test
    public void testUnsupportedTypeThrows()
    {
        try (IntVector vector = new IntVector("test", allocator)) {
            vector.allocateNew(1);
            Block block = createIntBlock(1);
            // RowType is not supported for write
            assertThatThrownBy(() ->
                    LancePageToArrowConverter.toArrowType(
                            com.facebook.presto.common.type.RowType.anonymous(
                                    java.util.List.of(INTEGER))))
                    .isInstanceOf(com.facebook.presto.spi.PrestoException.class);
        }
    }

    // Helper methods to create blocks
    private Block createBooleanBlock(boolean... values)
    {
        BlockBuilder builder = BOOLEAN.createBlockBuilder(null, values.length);
        for (boolean v : values) {
            BOOLEAN.writeBoolean(builder, v);
        }
        return builder.build();
    }

    private Block createIntBlock(int... values)
    {
        BlockBuilder builder = INTEGER.createBlockBuilder(null, values.length);
        for (int v : values) {
            INTEGER.writeLong(builder, v);
        }
        return builder.build();
    }

    private Block createBigintBlock(long... values)
    {
        BlockBuilder builder = BIGINT.createBlockBuilder(null, values.length);
        for (long v : values) {
            BIGINT.writeLong(builder, v);
        }
        return builder.build();
    }

    private Block createRealBlock(float... values)
    {
        BlockBuilder builder = REAL.createBlockBuilder(null, values.length);
        for (float v : values) {
            REAL.writeLong(builder, Float.floatToIntBits(v));
        }
        return builder.build();
    }

    private Block createDoubleBlock(double... values)
    {
        BlockBuilder builder = DOUBLE.createBlockBuilder(null, values.length);
        for (double v : values) {
            DOUBLE.writeDouble(builder, v);
        }
        return builder.build();
    }

    private Block createVarcharBlock(String... values)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, values.length);
        for (String v : values) {
            VARCHAR.writeSlice(builder, Slices.utf8Slice(v));
        }
        return builder.build();
    }

    private Block createVarbinaryBlock(byte[]... values)
    {
        BlockBuilder builder = VARBINARY.createBlockBuilder(null, values.length);
        for (byte[] v : values) {
            VARBINARY.writeSlice(builder, Slices.wrappedBuffer(v));
        }
        return builder.build();
    }

    private Block createDateBlock(int... daysSinceEpoch)
    {
        BlockBuilder builder = DateType.DATE.createBlockBuilder(null, daysSinceEpoch.length);
        for (int v : daysSinceEpoch) {
            DateType.DATE.writeLong(builder, v);
        }
        return builder.build();
    }

    private Block createTimestampBlock(long... millis)
    {
        BlockBuilder builder = TimestampType.TIMESTAMP.createBlockBuilder(null, millis.length);
        for (long v : millis) {
            TimestampType.TIMESTAMP.writeLong(builder, v);
        }
        return builder.build();
    }
}
