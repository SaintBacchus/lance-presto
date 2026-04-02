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

import com.facebook.presto.common.type.ArrayType;
import com.facebook.presto.spi.ColumnMetadata;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLancePageToArrowConverter
{
    @Test
    public void testToArrowTypeBool()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(BOOLEAN);
        assertThat(result).isEqualTo(ArrowType.Bool.INSTANCE);
    }

    @Test
    public void testToArrowTypeInt()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(INTEGER);
        assertThat(result).isInstanceOf(ArrowType.Int.class);
        assertThat(((ArrowType.Int) result).getBitWidth()).isEqualTo(32);
    }

    @Test
    public void testToArrowTypeBigint()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(BIGINT);
        assertThat(result).isInstanceOf(ArrowType.Int.class);
        assertThat(((ArrowType.Int) result).getBitWidth()).isEqualTo(64);
    }

    @Test
    public void testToArrowTypeReal()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(REAL);
        assertThat(result).isInstanceOf(ArrowType.FloatingPoint.class);
        assertThat(((ArrowType.FloatingPoint) result).getPrecision()).isEqualTo(FloatingPointPrecision.SINGLE);
    }

    @Test
    public void testToArrowTypeDouble()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(DOUBLE);
        assertThat(result).isInstanceOf(ArrowType.FloatingPoint.class);
        assertThat(((ArrowType.FloatingPoint) result).getPrecision()).isEqualTo(FloatingPointPrecision.DOUBLE);
    }

    @Test
    public void testToArrowTypeVarchar()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(VARCHAR);
        assertThat(result).isEqualTo(ArrowType.Utf8.INSTANCE);
    }

    @Test
    public void testToArrowTypeVarbinary()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(VARBINARY);
        assertThat(result).isEqualTo(ArrowType.Binary.INSTANCE);
    }

    @Test
    public void testToArrowTypeArray()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(new ArrayType(REAL));
        assertThat(result).isEqualTo(ArrowType.List.INSTANCE);
    }

    @Test
    public void testToArrowSchema()
    {
        List<ColumnMetadata> columns = List.of(
                new ColumnMetadata("id", BIGINT),
                new ColumnMetadata("name", VARCHAR),
                new ColumnMetadata("score", DOUBLE));

        Schema schema = LancePageToArrowConverter.toArrowSchema(columns);
        assertThat(schema.getFields()).hasSize(3);
        assertThat(schema.getFields().get(0).getName()).isEqualTo("id");
        assertThat(schema.getFields().get(1).getName()).isEqualTo("name");
        assertThat(schema.getFields().get(2).getName()).isEqualTo("score");
    }

    @Test
    public void testToArrowField()
    {
        Field field = LancePageToArrowConverter.toArrowField("col", INTEGER, true);
        assertThat(field.getName()).isEqualTo("col");
        assertThat(field.isNullable()).isTrue();
        assertThat(field.getType()).isInstanceOf(ArrowType.Int.class);
    }

    @Test
    public void testToArrowFieldArray()
    {
        Field field = LancePageToArrowConverter.toArrowField("vec", new ArrayType(REAL), false);
        assertThat(field.getName()).isEqualTo("vec");
        assertThat(field.getType()).isEqualTo(ArrowType.List.INSTANCE);
        assertThat(field.getChildren()).hasSize(1);
        assertThat(field.getChildren().get(0).getName()).isEqualTo("item");
    }

    @Test
    public void testToArrowTypeDate()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(com.facebook.presto.common.type.DateType.DATE);
        assertThat(result).isInstanceOf(ArrowType.Date.class);
    }

    @Test
    public void testToArrowTypeTimestamp()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(com.facebook.presto.common.type.TimestampType.TIMESTAMP);
        assertThat(result).isInstanceOf(ArrowType.Timestamp.class);
        assertThat(((ArrowType.Timestamp) result).getTimezone()).isNull();
    }

    @Test
    public void testToArrowTypeTimestampWithTz()
    {
        ArrowType result = LancePageToArrowConverter.toArrowType(com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE);
        assertThat(result).isInstanceOf(ArrowType.Timestamp.class);
        assertThat(((ArrowType.Timestamp) result).getTimezone()).isEqualTo("UTC");
    }

    @Test
    public void testToArrowTypeUnsupported()
    {
        assertThatThrownBy(() -> LancePageToArrowConverter.toArrowType(
                com.facebook.presto.common.type.RowType.anonymous(java.util.List.of(INTEGER))))
                .isInstanceOf(com.facebook.presto.spi.PrestoException.class);
    }

    @Test
    public void testToArrowFieldNonNullable()
    {
        Field field = LancePageToArrowConverter.toArrowField("col", INTEGER, false);
        assertThat(field.isNullable()).isFalse();
    }

    @Test
    public void testToArrowSchemaMultipleTypes()
    {
        List<ColumnMetadata> columns = List.of(
                new ColumnMetadata("bool_col", com.facebook.presto.common.type.BooleanType.BOOLEAN),
                new ColumnMetadata("int_col", INTEGER),
                new ColumnMetadata("bigint_col", BIGINT),
                new ColumnMetadata("real_col", REAL),
                new ColumnMetadata("double_col", DOUBLE),
                new ColumnMetadata("varchar_col", VARCHAR),
                new ColumnMetadata("varbinary_col", com.facebook.presto.common.type.VarbinaryType.VARBINARY),
                new ColumnMetadata("date_col", com.facebook.presto.common.type.DateType.DATE));

        Schema schema = LancePageToArrowConverter.toArrowSchema(columns);
        assertThat(schema.getFields()).hasSize(8);
    }
}
