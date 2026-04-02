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

import com.facebook.presto.common.type.ArrayType;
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
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

/**
 * Utility class that maps between Apache Arrow types and Presto types.
 */
public final class LanceTypeUtils
{
    private LanceTypeUtils() {}

    /**
     * Converts an Arrow {@link Field} to a Presto {@link Type}.
     *
     * @param field the Arrow field
     * @return corresponding Presto type
     * @throws UnsupportedOperationException if the Arrow type has no Presto equivalent
     */
    public static Type fromArrowField(Field field)
    {
        return fromArrowType(field.getType(), field);
    }

    private static Type fromArrowType(ArrowType arrowType, Field field)
    {
        switch (arrowType.getTypeID()) {
            case Bool:
                return BooleanType.BOOLEAN;

            case Int: {
                ArrowType.Int intType = (ArrowType.Int) arrowType;
                switch (intType.getBitWidth()) {
                    case 8:
                        return TinyintType.TINYINT;
                    case 16:
                        return SmallintType.SMALLINT;
                    case 32:
                        return IntegerType.INTEGER;
                    case 64:
                        return BigintType.BIGINT;
                    default:
                        throw new UnsupportedOperationException("Unsupported integer bit width: " + intType.getBitWidth());
                }
            }

            case FloatingPoint: {
                ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) arrowType;
                if (fpType.getPrecision() == FloatingPointPrecision.SINGLE
                        || fpType.getPrecision() == FloatingPointPrecision.HALF) {
                    return RealType.REAL;
                }
                return DoubleType.DOUBLE;
            }

            case Utf8:
            case LargeUtf8:
                return VarcharType.VARCHAR;

            case Binary:
            case LargeBinary:
            case FixedSizeBinary:
                return VarbinaryType.VARBINARY;

            case Date: {
                ArrowType.Date dateType = (ArrowType.Date) arrowType;
                if (dateType.getUnit() == DateUnit.DAY) {
                    return DateType.DATE;
                }
                // MILLISECOND date: represent as bigint epoch-ms
                return BigintType.BIGINT;
            }

            case Timestamp: {
                return TimestampType.TIMESTAMP;
            }

            case List:
            case LargeList: {
                if (field.getChildren() != null && !field.getChildren().isEmpty()) {
                    Type elementType = fromArrowField(field.getChildren().get(0));
                    return new ArrayType(elementType);
                }
                return new ArrayType(VarcharType.VARCHAR);
            }

            case FixedSizeList: {
                if (field.getChildren() != null && !field.getChildren().isEmpty()) {
                    Type elementType = fromArrowField(field.getChildren().get(0));
                    return new ArrayType(elementType);
                }
                return new ArrayType(RealType.REAL);
            }

            default:
                throw new UnsupportedOperationException(
                        "Unsupported Arrow type: " + arrowType.getTypeID() + " (" + arrowType + ")");
        }
    }
}
