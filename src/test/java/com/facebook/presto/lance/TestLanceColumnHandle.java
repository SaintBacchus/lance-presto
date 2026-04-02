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
import com.facebook.presto.common.type.Type;
import com.facebook.presto.spi.ColumnMetadata;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.lance.schema.LanceField;

import java.util.List;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DateType.DATE;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestLanceColumnHandle
{
    @Test
    public void testBasicConstruction()
    {
        LanceColumnHandle handle = new LanceColumnHandle("col1", VARCHAR, true, 0);
        assertThat(handle.getName()).isEqualTo("col1");
        assertThat(handle.getPrestoType()).isEqualTo(VARCHAR);
        assertThat(handle.isNullable()).isTrue();
        assertThat(handle.getFieldId()).isEqualTo(0);
    }

    @Test
    public void testColumnMetadata()
    {
        LanceColumnHandle handle = new LanceColumnHandle("age", INTEGER, false, 1);
        ColumnMetadata metadata = handle.getColumnMetadata();
        assertThat(metadata.getName()).isEqualTo("age");
        assertThat(metadata.getType()).isEqualTo(INTEGER);
    }

    @Test
    public void testEquality()
    {
        LanceColumnHandle h1 = new LanceColumnHandle("col", BIGINT, true, 5);
        LanceColumnHandle h2 = new LanceColumnHandle("col", BIGINT, true, 5);
        LanceColumnHandle h3 = new LanceColumnHandle("other", BIGINT, true, 6);

        assertThat(h1).isEqualTo(h2);
        assertThat(h1).isNotEqualTo(h3);
        assertThat(h1.hashCode()).isEqualTo(h2.hashCode());
    }

    @Test
    public void testEqualsSameInstance()
    {
        LanceColumnHandle h = new LanceColumnHandle("col", BIGINT, true, 5);
        assertThat(h).isEqualTo(h);
    }

    @Test
    public void testEqualsNull()
    {
        LanceColumnHandle h = new LanceColumnHandle("col", BIGINT, true, 5);
        assertThat(h).isNotEqualTo(null);
    }

    @Test
    public void testEqualsDifferentClass()
    {
        LanceColumnHandle h = new LanceColumnHandle("col", BIGINT, true, 5);
        assertThat(h).isNotEqualTo("not a column handle");
    }

    @Test
    public void testArrowTypeBool()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.Bool.INSTANCE);
        assertThat(result).isEqualTo(BOOLEAN);
    }

    @Test
    public void testArrowTypeInt32()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.Int(32, true));
        assertThat(result).isEqualTo(INTEGER);
    }

    @Test
    public void testArrowTypeInt64()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.Int(64, true));
        assertThat(result).isEqualTo(BIGINT);
    }

    @Test
    public void testArrowTypeFloat()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        assertThat(result).isEqualTo(REAL);
    }

    @Test
    public void testArrowTypeDouble()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE));
        assertThat(result).isEqualTo(DOUBLE);
    }

    @Test
    public void testArrowTypeUtf8()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.Utf8.INSTANCE);
        assertThat(result).isEqualTo(VARCHAR);
    }

    @Test
    public void testArrowTypeBinary()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.Binary.INSTANCE);
        assertThat(result).isEqualTo(VARBINARY);
    }

    @Test
    public void testArrowTypeDate()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY));
        assertThat(result).isEqualTo(DATE);
    }

    @Test
    public void testArrowTypeList()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.List.INSTANCE);
        assertThat(result).isInstanceOf(ArrayType.class);
    }

    @Test
    public void testUnsupportedArrowType()
    {
        assertThatThrownBy(() -> LanceColumnHandle.toPrestoType(new ArrowType.Duration(org.apache.arrow.vector.types.TimeUnit.SECOND)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testArrowTypeLargeUtf8()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.LargeUtf8.INSTANCE);
        assertThat(result).isEqualTo(VARCHAR);
    }

    @Test
    public void testArrowTypeLargeBinary()
    {
        Type result = LanceColumnHandle.toPrestoType(ArrowType.LargeBinary.INSTANCE);
        assertThat(result).isEqualTo(VARBINARY);
    }

    @Test
    public void testArrowTypeTimestampNoTz()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null));
        assertThat(result).isInstanceOf(com.facebook.presto.common.type.TimestampType.class);
    }

    @Test
    public void testArrowTypeTimestampWithTz()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"));
        assertThat(result).isInstanceOf(com.facebook.presto.common.type.TimestampWithTimeZoneType.class);
    }

    @Test
    public void testArrowTypeFixedSizeList()
    {
        Type result = LanceColumnHandle.toPrestoType(new ArrowType.FixedSizeList(128));
        assertThat(result).isInstanceOf(ArrayType.class);
    }

    @Test
    public void testToString()
    {
        LanceColumnHandle handle = new LanceColumnHandle("col1", VARCHAR, true, 0);
        assertThat(handle.toString()).isEqualTo("col1:varchar");
    }

    @Test
    public void testShortConstructor()
    {
        LanceColumnHandle handle = new LanceColumnHandle("col", INTEGER, false);
        assertThat(handle.getFieldId()).isEqualTo(-1);
        assertThat(handle.isNullable()).isFalse();
    }

    @Test
    public void testToPrestoTypeFromLanceFieldFixedSizeList()
    {
        LanceField child = mock(LanceField.class);
        when(child.getType()).thenReturn(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));
        when(child.getChildren()).thenReturn(List.of());

        LanceField field = mock(LanceField.class);
        when(field.getType()).thenReturn(new ArrowType.FixedSizeList(128));
        when(field.getChildren()).thenReturn(List.of(child));

        Type result = LanceColumnHandle.toPrestoType(field);
        assertThat(result).isInstanceOf(ArrayType.class);
        assertThat(((ArrayType) result).getElementType()).isEqualTo(REAL);
    }

    @Test
    public void testToPrestoTypeFromLanceFieldFixedSizeListNoChildren()
    {
        LanceField field = mock(LanceField.class);
        when(field.getType()).thenReturn(new ArrowType.FixedSizeList(128));
        when(field.getChildren()).thenReturn(List.of());

        Type result = LanceColumnHandle.toPrestoType(field);
        assertThat(result).isInstanceOf(ArrayType.class);
        assertThat(((ArrayType) result).getElementType()).isEqualTo(REAL);
    }

    @Test
    public void testToPrestoTypeFromLanceFieldList()
    {
        LanceField child = mock(LanceField.class);
        when(child.getType()).thenReturn(new ArrowType.Int(32, true));
        when(child.getChildren()).thenReturn(List.of());

        LanceField field = mock(LanceField.class);
        when(field.getType()).thenReturn(ArrowType.List.INSTANCE);
        when(field.getChildren()).thenReturn(List.of(child));

        Type result = LanceColumnHandle.toPrestoType(field);
        assertThat(result).isInstanceOf(ArrayType.class);
        assertThat(((ArrayType) result).getElementType()).isEqualTo(INTEGER);
    }

    @Test
    public void testToPrestoTypeFromLanceFieldListNoChildren()
    {
        LanceField field = mock(LanceField.class);
        when(field.getType()).thenReturn(ArrowType.List.INSTANCE);
        when(field.getChildren()).thenReturn(List.of());

        Type result = LanceColumnHandle.toPrestoType(field);
        assertThat(result).isInstanceOf(ArrayType.class);
        assertThat(((ArrayType) result).getElementType()).isEqualTo(REAL);
    }

    @Test
    public void testToPrestoTypeFromLanceFieldSimple()
    {
        LanceField field = mock(LanceField.class);
        when(field.getType()).thenReturn(ArrowType.Utf8.INSTANCE);
        when(field.getChildren()).thenReturn(List.of());

        Type result = LanceColumnHandle.toPrestoType(field);
        assertThat(result).isEqualTo(VARCHAR);
    }
}
