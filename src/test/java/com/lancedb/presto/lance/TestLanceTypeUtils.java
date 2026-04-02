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
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLanceTypeUtils
{
    private static Field simpleField(String name, ArrowType type)
    {
        return new Field(name, FieldType.nullable(type), null);
    }

    @Test
    public void testBooleanMapping()
    {
        Type type = LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Bool()));
        assertThat(type).isEqualTo(BooleanType.BOOLEAN);
    }

    @Test
    public void testIntegerMappings()
    {
        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Int(8, true))))
                .isEqualTo(TinyintType.TINYINT);

        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Int(16, true))))
                .isEqualTo(SmallintType.SMALLINT);

        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Int(32, true))))
                .isEqualTo(IntegerType.INTEGER);

        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Int(64, true))))
                .isEqualTo(BigintType.BIGINT);
    }

    @Test
    public void testFloatingPointMappings()
    {
        assertThat(LanceTypeUtils.fromArrowField(
                simpleField("f", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))))
                .isEqualTo(RealType.REAL);

        assertThat(LanceTypeUtils.fromArrowField(
                simpleField("f", new ArrowType.FloatingPoint(FloatingPointPrecision.HALF))))
                .isEqualTo(RealType.REAL);

        assertThat(LanceTypeUtils.fromArrowField(
                simpleField("f", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE))))
                .isEqualTo(DoubleType.DOUBLE);
    }

    @Test
    public void testStringMappings()
    {
        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Utf8())))
                .isEqualTo(VarcharType.VARCHAR);

        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.LargeUtf8())))
                .isEqualTo(VarcharType.VARCHAR);
    }

    @Test
    public void testBinaryMappings()
    {
        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Binary())))
                .isEqualTo(VarbinaryType.VARBINARY);

        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.LargeBinary())))
                .isEqualTo(VarbinaryType.VARBINARY);
    }

    @Test
    public void testDateMapping()
    {
        assertThat(LanceTypeUtils.fromArrowField(simpleField("f", new ArrowType.Date(DateUnit.DAY))))
                .isEqualTo(DateType.DATE);
    }

    @Test
    public void testTimestampMapping()
    {
        assertThat(LanceTypeUtils.fromArrowField(
                simpleField("f", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"))))
                .isEqualTo(TimestampType.TIMESTAMP);
    }

    @Test
    public void testUnsupportedTypeThrows()
    {
        assertThatThrownBy(() -> LanceTypeUtils.fromArrowField(
                simpleField("f", new ArrowType.Duration(TimeUnit.SECOND))))
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
