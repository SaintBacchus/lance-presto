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
import com.facebook.presto.common.type.BigintType;
import com.facebook.presto.common.type.BooleanType;
import com.facebook.presto.common.type.DateType;
import com.facebook.presto.common.type.DoubleType;
import com.facebook.presto.common.type.IntegerType;
import com.facebook.presto.common.type.RealType;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TimestampWithTimeZoneType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.VarbinaryType;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.lance.schema.LanceField;

import java.util.Objects;

import static java.util.Objects.requireNonNull;

public class LanceColumnHandle
        implements ColumnHandle
{
    private final String name;
    private final Type prestoType;
    private final boolean isNullable;
    private final int fieldId;

    @JsonCreator
    public LanceColumnHandle(
            @JsonProperty("name") String name,
            @JsonProperty("prestoType") Type prestoType,
            @JsonProperty("isNullable") boolean isNullable,
            @JsonProperty("fieldId") int fieldId)
    {
        this.name = requireNonNull(name, "name is null");
        this.prestoType = requireNonNull(prestoType, "prestoType is null");
        this.isNullable = isNullable;
        this.fieldId = fieldId;
    }

    public LanceColumnHandle(String name, Type prestoType, boolean isNullable)
    {
        this(name, prestoType, isNullable, -1);
    }

    @JsonProperty
    public String getName()
    {
        return name;
    }

    @JsonProperty
    public Type getPrestoType()
    {
        return prestoType;
    }

    @JsonProperty
    public boolean isNullable()
    {
        return isNullable;
    }

    @JsonProperty
    public int getFieldId()
    {
        return fieldId;
    }

    @JsonIgnore
    public ColumnMetadata getColumnMetadata()
    {
        return new ColumnMetadata(name, prestoType);
    }

    public static Type toPrestoType(LanceField field)
    {
        ArrowType type = field.getType();

        if (type instanceof ArrowType.FixedSizeList) {
            Type elementType = RealType.REAL;
            if (!field.getChildren().isEmpty()) {
                elementType = toPrestoType(field.getChildren().get(0));
            }
            return new ArrayType(elementType);
        }

        if (type instanceof ArrowType.List) {
            Type elementType = RealType.REAL;
            if (!field.getChildren().isEmpty()) {
                elementType = toPrestoType(field.getChildren().get(0));
            }
            return new ArrayType(elementType);
        }

        return toPrestoType(type);
    }

    public static Type toPrestoType(ArrowType type)
    {
        if (type instanceof ArrowType.Bool) {
            return BooleanType.BOOLEAN;
        }
        else if (type instanceof ArrowType.Int intType) {
            if (intType.getBitWidth() == 32) {
                return IntegerType.INTEGER;
            }
            else if (intType.getBitWidth() == 64) {
                return BigintType.BIGINT;
            }
        }
        else if (type instanceof ArrowType.FloatingPoint fpType) {
            if (fpType.getPrecision() == FloatingPointPrecision.DOUBLE) {
                return DoubleType.DOUBLE;
            }
            return RealType.REAL;
        }
        else if (type instanceof ArrowType.Utf8 || type instanceof ArrowType.LargeUtf8) {
            return VarcharType.VARCHAR;
        }
        else if (type instanceof ArrowType.Binary || type instanceof ArrowType.LargeBinary) {
            return VarbinaryType.VARBINARY;
        }
        else if (type instanceof ArrowType.Date) {
            return DateType.DATE;
        }
        else if (type instanceof ArrowType.Timestamp tsType) {
            if (tsType.getTimezone() != null && !tsType.getTimezone().isEmpty()) {
                return TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE;
            }
            return TimestampType.TIMESTAMP;
        }
        else if (type instanceof ArrowType.List || type instanceof ArrowType.FixedSizeList) {
            return new ArrayType(RealType.REAL);
        }
        throw new UnsupportedOperationException("Unsupported arrow type: " + type);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LanceColumnHandle that = (LanceColumnHandle) o;
        return fieldId == that.fieldId && Objects.equals(name, that.name);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(name, fieldId);
    }

    @Override
    public String toString()
    {
        return name + ":" + prestoType;
    }
}
