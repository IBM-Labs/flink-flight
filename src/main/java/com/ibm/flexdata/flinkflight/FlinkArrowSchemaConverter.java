//
// Copyright IBM Corp. 2026
// SPDX-License-Identifier: Apache-2.0
//

package com.ibm.flexdata.flinkflight;

import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts between Flink {@link RowType} and Arrow {@link Schema}.
 *
 * <p>Used by both {@link FlightSink} (to derive the Arrow schema for {@code startPut})
 * and can be used by {@link FlightSource} readers to validate schemas on read.
 */
public final class FlinkArrowSchemaConverter {

    private FlinkArrowSchemaConverter() {}

    /**
     * Derives an Arrow {@link Schema} from a Flink {@link RowType}.
     *
     * @param rowType the Flink row type
     * @return the corresponding Arrow schema
     */
    public static Schema toArrowSchema(RowType rowType) {
        List<Field> fields = new ArrayList<>(rowType.getFieldCount());
        List<RowType.RowField> rowFields = rowType.getFields();
        for (RowType.RowField rowField : rowFields) {
            fields.add(toArrowField(rowField.getName(), rowField.getType()));
        }
        return new Schema(fields);
    }

    private static Field toArrowField(String name, LogicalType type) {
        boolean nullable = type.isNullable();
        ArrowType arrowType = toArrowType(type);
        FieldType fieldType = new FieldType(nullable, arrowType, null);
        return new Field(name, fieldType, java.util.Collections.emptyList());
    }

    private static ArrowType toArrowType(LogicalType type) {
        switch (type.getTypeRoot()) {
            case BOOLEAN:
                return new ArrowType.Bool();
            case TINYINT:
                return new ArrowType.Int(8, true);
            case SMALLINT:
                return new ArrowType.Int(16, true);
            case INTEGER:
                return new ArrowType.Int(32, true);
            case BIGINT:
                return new ArrowType.Int(64, true);
            case FLOAT:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case DOUBLE:
                return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case DECIMAL: {
                DecimalType dt = (DecimalType) type;
                return new ArrowType.Decimal(dt.getPrecision(), dt.getScale(), 128);
            }
            case CHAR:
            case VARCHAR:
                return new ArrowType.Utf8();
            case BINARY:
            case VARBINARY:
                return new ArrowType.Binary();
            case DATE:
                return new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY);
            case TIME_WITHOUT_TIME_ZONE:
                return new ArrowType.Time(TimeUnit.MILLISECOND, 32);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
            default:
                throw new UnsupportedOperationException(
                        "Unsupported Flink type for Arrow schema conversion: " + type);
        }
    }
}
