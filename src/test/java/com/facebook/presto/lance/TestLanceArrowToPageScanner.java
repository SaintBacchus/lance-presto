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
import com.facebook.presto.common.block.Block;
import com.facebook.presto.common.type.ArrayType;
import io.airlift.slice.Slice;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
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
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lance.ipc.LanceScanner;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DateType.DATE;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.TimestampType.TIMESTAMP;
import static com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestLanceArrowToPageScanner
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
    public void testReadIntegerColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector vec = (IntVector) root.getVector("id");
            vec.allocateNew(3);
            vec.set(0, 10);
            vec.set(1, 20);
            vec.set(2, 30);
            vec.setValueCount(3);
            root.setRowCount(3);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("id", INTEGER, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(INTEGER));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(block.getPositionCount()).isEqualTo(3);
            assertThat(INTEGER.getLong(block, 0)).isEqualTo(10);
            assertThat(INTEGER.getLong(block, 1)).isEqualTo(20);
            assertThat(INTEGER.getLong(block, 2)).isEqualTo(30);

            assertThat(scanner.read()).isFalse();
            scanner.close();
        }
    }

    @Test
    public void testReadBigintColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("val", new ArrowType.Int(64, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            BigIntVector vec = (BigIntVector) root.getVector("val");
            vec.allocateNew(2);
            vec.set(0, 100L);
            vec.set(1, 200L);
            vec.setValueCount(2);
            root.setRowCount(2);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("val", BIGINT, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(BIGINT));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(BIGINT.getLong(block, 0)).isEqualTo(100L);
            assertThat(BIGINT.getLong(block, 1)).isEqualTo(200L);
            scanner.close();
        }
    }

    @Test
    public void testReadUInt8Column()
    {
        Schema schema = new Schema(List.of(Field.nullable("val", new ArrowType.Int(64, false))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            UInt8Vector vec = (UInt8Vector) root.getVector("val");
            vec.allocateNew(1);
            vec.set(0, 42L);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("val", BIGINT, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(BIGINT));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(BIGINT.getLong(block, 0)).isEqualTo(42L);
            scanner.close();
        }
    }

    @Test
    public void testReadBooleanColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("flag", ArrowType.Bool.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            BitVector vec = (BitVector) root.getVector("flag");
            vec.allocateNew(2);
            vec.set(0, 1);
            vec.set(1, 0);
            vec.setValueCount(2);
            root.setRowCount(2);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("flag", BOOLEAN, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(BOOLEAN));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(BOOLEAN.getBoolean(block, 0)).isTrue();
            assertThat(BOOLEAN.getBoolean(block, 1)).isFalse();
            scanner.close();
        }
    }

    @Test
    public void testReadRealColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("f", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            Float4Vector vec = (Float4Vector) root.getVector("f");
            vec.allocateNew(1);
            vec.set(0, 3.14f);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("f", REAL, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(REAL));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            float val = Float.intBitsToFloat((int) REAL.getLong(block, 0));
            assertThat(val).isEqualTo(3.14f);
            scanner.close();
        }
    }

    @Test
    public void testReadDoubleColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("d", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            Float8Vector vec = (Float8Vector) root.getVector("d");
            vec.allocateNew(1);
            vec.set(0, 2.718);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("d", DOUBLE, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(DOUBLE));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(DOUBLE.getDouble(block, 0)).isEqualTo(2.718);
            scanner.close();
        }
    }

    @Test
    public void testReadVarcharColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("name", ArrowType.Utf8.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            VarCharVector vec = (VarCharVector) root.getVector("name");
            vec.allocateNew(2);
            vec.set(0, "hello".getBytes());
            vec.set(1, "world".getBytes());
            vec.setValueCount(2);
            root.setRowCount(2);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("name", VARCHAR, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(VARCHAR));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(VARCHAR.getSlice(block, 0).toStringUtf8()).isEqualTo("hello");
            assertThat(VARCHAR.getSlice(block, 1).toStringUtf8()).isEqualTo("world");
            scanner.close();
        }
    }

    @Test
    public void testReadLargeVarcharColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("name", ArrowType.LargeUtf8.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            LargeVarCharVector vec = (LargeVarCharVector) root.getVector("name");
            vec.allocateNew(1);
            vec.set(0, "large_text".getBytes());
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("name", VARCHAR, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(VARCHAR));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(VARCHAR.getSlice(block, 0).toStringUtf8()).isEqualTo("large_text");
            scanner.close();
        }
    }

    @Test
    public void testReadVarbinaryColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("data", ArrowType.Binary.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            VarBinaryVector vec = (VarBinaryVector) root.getVector("data");
            vec.allocateNew(1);
            vec.set(0, new byte[] {1, 2, 3});
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("data", VARBINARY, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(VARBINARY));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            Slice slice = VARBINARY.getSlice(block, 0);
            assertThat(slice.getBytes()).isEqualTo(new byte[] {1, 2, 3});
            scanner.close();
        }
    }

    @Test
    public void testReadDateColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("dt", new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            DateDayVector vec = (DateDayVector) root.getVector("dt");
            vec.allocateNew(1);
            vec.set(0, 18000);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("dt", DATE, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(DATE));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(DATE.getLong(block, 0)).isEqualTo(18000);
            scanner.close();
        }
    }

    @Test
    public void testReadTimestampColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("ts", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            TimeStampMicroVector vec = (TimeStampMicroVector) root.getVector("ts");
            vec.allocateNew(1);
            vec.set(0, 1000000L); // 1 second in micros
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("ts", TIMESTAMP, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(TIMESTAMP));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            // Presto TIMESTAMP is millis, Arrow is micros, so 1000000 / 1000 = 1000
            assertThat(TIMESTAMP.getLong(block, 0)).isEqualTo(1000L);
            scanner.close();
        }
    }

    @Test
    public void testReadTimestampTzColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("ts", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            TimeStampMicroTZVector vec = (TimeStampMicroTZVector) root.getVector("ts");
            vec.allocateNew(1);
            vec.set(0, 2000000L); // 2 seconds in micros
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("ts", TIMESTAMP_WITH_TIME_ZONE, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(TIMESTAMP_WITH_TIME_ZONE));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(block.getPositionCount()).isEqualTo(1);
            scanner.close();
        }
    }

    @Test
    public void testReadNullValues()
    {
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector vec = (IntVector) root.getVector("id");
            vec.allocateNew(3);
            vec.set(0, 10);
            vec.setNull(1);
            vec.set(2, 30);
            vec.setValueCount(3);
            root.setRowCount(3);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("id", INTEGER, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(INTEGER));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(INTEGER.getLong(block, 0)).isEqualTo(10);
            assertThat(block.isNull(1)).isTrue();
            assertThat(INTEGER.getLong(block, 2)).isEqualTo(30);
            scanner.close();
        }
    }

    @Test
    public void testReadFixedSizeListColumn()
    {
        Field elementField = Field.nullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        FieldType fslType = new FieldType(true, new ArrowType.FixedSizeList(3), null);
        Field listField = new Field("vec", fslType, List.of(elementField));
        Schema schema = new Schema(List.of(listField));

        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            FixedSizeListVector listVec = (FixedSizeListVector) root.getVector("vec");
            listVec.allocateNew();
            Float4Vector dataVec = (Float4Vector) listVec.getDataVector();
            // Row 0: [1.0, 2.0, 3.0]
            dataVec.set(0, 1.0f);
            dataVec.set(1, 2.0f);
            dataVec.set(2, 3.0f);
            dataVec.setValueCount(3);
            listVec.setNotNull(0);
            listVec.setValueCount(1);
            root.setRowCount(1);

            ArrayType arrayType = new ArrayType(REAL);
            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("vec", arrayType, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(arrayType));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(block.getPositionCount()).isEqualTo(1);
            scanner.close();
        }
    }

    @Test
    public void testGetLastBatchBytes()
    {
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector vec = (IntVector) root.getVector("id");
            vec.allocateNew(10);
            for (int i = 0; i < 10; i++) {
                vec.set(i, i);
            }
            vec.setValueCount(10);
            root.setRowCount(10);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("id", INTEGER, true, 0));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            assertThat(scanner.getLastBatchBytes()).isGreaterThan(0);
            scanner.close();
        }
    }

    @Test
    public void testReadTimestampMicroForTzType()
    {
        // TimeStampMicroVector (no TZ) mapped to TIMESTAMP_WITH_TIME_ZONE
        Schema schema = new Schema(List.of(Field.nullable("ts", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            TimeStampMicroVector vec = (TimeStampMicroVector) root.getVector("ts");
            vec.allocateNew(1);
            vec.set(0, 3000000L);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("ts", TIMESTAMP_WITH_TIME_ZONE, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(TIMESTAMP_WITH_TIME_ZONE));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(block.getPositionCount()).isEqualTo(1);
            scanner.close();
        }
    }

    @Test
    public void testReadTimestampTzForPlainTimestamp()
    {
        // TimeStampMicroTZVector mapped to plain TIMESTAMP
        Schema schema = new Schema(List.of(Field.nullable("ts", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            TimeStampMicroTZVector vec = (TimeStampMicroTZVector) root.getVector("ts");
            vec.allocateNew(1);
            vec.set(0, 5000000L);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("ts", TIMESTAMP, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(TIMESTAMP));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(TIMESTAMP.getLong(block, 0)).isEqualTo(5000L);
            scanner.close();
        }
    }

    @Test
    public void testReadListColumn()
    {
        Field elementField = Field.nullable("item", new ArrowType.Int(32, true));
        FieldType listType = new FieldType(true, ArrowType.List.INSTANCE, null);
        Field listField = new Field("arr", listType, List.of(elementField));
        Schema schema = new Schema(List.of(listField));

        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            ListVector listVec = (ListVector) root.getVector("arr");
            listVec.allocateNew();
            org.apache.arrow.vector.complex.impl.UnionListWriter writer = listVec.getWriter();
            writer.startList();
            writer.integer().writeInt(10);
            writer.integer().writeInt(20);
            writer.endList();
            writer.setValueCount(1);
            root.setRowCount(1);

            ArrayType arrayType = new ArrayType(INTEGER);
            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("arr", arrayType, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(arrayType));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(block.getPositionCount()).isEqualTo(1);
            scanner.close();
        }
    }

    @Test
    public void testReadLargeVarbinaryColumn()
    {
        Schema schema = new Schema(List.of(Field.nullable("data", ArrowType.LargeBinary.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            org.apache.arrow.vector.LargeVarBinaryVector vec =
                    (org.apache.arrow.vector.LargeVarBinaryVector) root.getVector("data");
            vec.allocateNew(1);
            vec.set(0, new byte[] {9, 8, 7});
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("data", VARBINARY, true, 0));
            PageBuilder pageBuilder = new PageBuilder(List.of(VARBINARY));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            Block block = pageBuilder.build().getBlock(0);
            assertThat(VARBINARY.getSlice(block, 0).getBytes()).isEqualTo(new byte[] {9, 8, 7});
            scanner.close();
        }
    }

    @Test
    public void testMultipleColumns()
    {
        Schema schema = new Schema(List.of(
                Field.nullable("id", new ArrowType.Int(32, true)),
                Field.nullable("name", ArrowType.Utf8.INSTANCE)));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector idVec = (IntVector) root.getVector("id");
            VarCharVector nameVec = (VarCharVector) root.getVector("name");
            idVec.allocateNew(2);
            nameVec.allocateNew(2);
            idVec.set(0, 1);
            idVec.set(1, 2);
            nameVec.set(0, "alice".getBytes());
            nameVec.set(1, "bob".getBytes());
            idVec.setValueCount(2);
            nameVec.setValueCount(2);
            root.setRowCount(2);

            List<LanceColumnHandle> columns = List.of(
                    new LanceColumnHandle("id", INTEGER, true, 0),
                    new LanceColumnHandle("name", VARCHAR, true, 1));
            PageBuilder pageBuilder = new PageBuilder(List.of(INTEGER, VARCHAR));

            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator);
            LanceArrowToPageScanner scanner = createScanner(columns, reader);

            assertThat(scanner.read()).isTrue();
            scanner.convert(pageBuilder);
            var page = pageBuilder.build();
            assertThat(INTEGER.getLong(page.getBlock(0), 0)).isEqualTo(1);
            assertThat(VARCHAR.getSlice(page.getBlock(1), 0).toStringUtf8()).isEqualTo("alice");
            scanner.close();
        }
    }

    @Test
    public void testCloseHandlesIOException()
    {
        // Test that close() handles IOException from arrowReader.close() gracefully
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            IntVector vec = (IntVector) root.getVector("id");
            vec.allocateNew(1);
            vec.set(0, 1);
            vec.setValueCount(1);
            root.setRowCount(1);

            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("id", INTEGER, true, 0));
            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator) {
                @Override
                public void close() throws IOException
                {
                    throw new IOException("simulated close error");
                }
            };
            LanceArrowToPageScanner scanner = createScanner(columns, reader);
            // Should not throw even though close() throws IOException
            scanner.close();
        }
    }

    @Test
    public void testReadEmptyBatch()
    {
        Schema schema = new Schema(List.of(Field.nullable("id", new ArrowType.Int(32, true))));
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            // Empty reader - no batches loaded
            TestArrowReaderAdapter reader = new TestArrowReaderAdapter(root, allocator) {
                @Override
                public boolean loadNextBatch()
                {
                    return false;
                }
            };
            List<LanceColumnHandle> columns = List.of(new LanceColumnHandle("id", INTEGER, true, 0));
            LanceArrowToPageScanner scanner = createScanner(columns, reader);
            assertThat(scanner.read()).isFalse();
            assertThat(scanner.getLastBatchBytes()).isEqualTo(0);
            scanner.close();
        }
    }

    // Helper to create scanner with a test reader
    private LanceArrowToPageScanner createScanner(List<LanceColumnHandle> columns, TestArrowReaderAdapter reader)
    {
        ScannerFactory factory = new ScannerFactory() {
            @Override
            public org.lance.ipc.LanceScanner open(String tablePath, BufferAllocator alloc,
                    List<String> cols, Map<String, String> storageOptions,
                    OptionalLong limit, String userIdentity, Long datasetVersion)
            {
                return reader.getLanceScanner();
            }

            @Override
            public void close() {}
        };

        return new LanceArrowToPageScanner(
                allocator, "/test", columns, factory,
                Map.of(), OptionalLong.empty(), "test", null);
    }

    /**
     * Test adapter that wraps a VectorSchemaRoot as an ArrowReader for testing.
     */
    static class TestArrowReaderAdapter extends ArrowReader
    {
        private final VectorSchemaRoot root;
        private final AtomicBoolean loaded = new AtomicBoolean(false);

        TestArrowReaderAdapter(VectorSchemaRoot root, BufferAllocator allocator)
        {
            super(allocator);
            this.root = root;
        }

        @Override
        public boolean loadNextBatch() throws IOException
        {
            return loaded.compareAndSet(false, true);
        }

        @Override
        public VectorSchemaRoot getVectorSchemaRoot() throws IOException
        {
            return root;
        }

        @Override
        public long bytesRead()
        {
            return 0;
        }

        @Override
        protected void closeReadSource() throws IOException {}

        @Override
        protected Schema readSchema() throws IOException
        {
            return root.getSchema();
        }

        LanceScanner getLanceScanner()
        {
            LanceScanner mockScanner = mock(LanceScanner.class);
            when(mockScanner.scanBatches()).thenReturn(TestArrowReaderAdapter.this);
            return mockScanner;
        }
    }
}
