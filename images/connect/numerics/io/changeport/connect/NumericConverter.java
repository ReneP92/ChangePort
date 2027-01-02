package io.changeport.connect;

import io.debezium.connector.postgresql.UnchangedToastedReplicationMessageColumn;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.jdbc.JdbcValueConverters.DecimalMode;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.math.BigDecimal;
import java.sql.Array;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.function.Supplier;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;

/**
 * Converts Postgres's numeric, and arrays of it, to what Debezium does, except
 * for NaN, Infinity and -Infinity. Debezium fails on them, which stops a
 * source for good if the column is its table's key or NOT NULL, and writes the
 * column's default if it has one. This puts an {@link Unwritable} in their
 * place, for {@link UnwritableNumerics}.
 */
public class NumericConverter implements CustomConverter<SchemaBuilder, RelationalColumn> {
    private static final int NUMERIC = 1700;
    private static final int NUMERIC_ARRAY = 1231;

    /** The length the JDBC driver gives a numeric without a precision. */
    private static final int NO_PRECISION = 131089;

    /** The length Debezium gives a column without one. */
    private static final int NOT_SET = -1;

    @Override
    public void configure(Properties properties) {}

    @Override
    public void converterFor(RelationalColumn column, ConverterRegistration<SchemaBuilder> registration) {
        switch (column.nativeType()) {
            case NUMERIC -> {
                Numeric numeric = new Numeric(column, schema(column));
                registration.register(numeric.builder,
                        value -> isAbsent(value) ? absent(column, () -> numeric.write(BigDecimal.ZERO)) : numeric.convert(value));
            }
            case NUMERIC_ARRAY -> {
                Numeric element = new Numeric(column, schema(column).optional());
                registration.register(SchemaBuilder.array(element.builder.build()),
                        value -> isAbsent(value) ? absent(column, List::of) : switch (value) {
                            case Array array -> elements(element, array);
                            // The column's default, which Debezium has converted.
                            case List<?> list -> list;
                            default -> throw unknown(column, value);
                        });
            }
            default -> { }
        }
    }

    private static boolean variableScale(RelationalColumn column) {
        int length = column.length().orElse(NOT_SET);
        return (length == 0 || length == NO_PRECISION) && column.scale().orElse(0) == 0;
    }

    private static SchemaBuilder schema(RelationalColumn column) {
        return variableScale(column)
                ? VariableScaleDecimal.builder()
                : SpecialValueDecimal.builder(DecimalMode.PRECISE, column.length().orElse(NOT_SET), column.scale().orElse(0));
    }

    /**
     * Whether Postgres did not send the value: a deleted row's besides its key,
     * or a large one that an update left as it was, which our patch of Debezium
     * names in a header.
     */
    private static boolean isAbsent(Object value) {
        return value == null || UnchangedToastedReplicationMessageColumn.isUnchangedToastedValue(value);
    }

    private static ConnectException unknown(RelationalColumn column, Object value) {
        return new ConnectException("Column " + column.name() + " has a value of an unknown kind: " + value.getClass().getName());
    }

    /** What Debezium writes for a value that is absent. */
    private static Object absent(RelationalColumn column, Supplier<Object> zero) {
        if (column.isOptional()) {
            return null;
        }
        return column.hasDefaultValue() && column.defaultValue() != null ? column.defaultValue() : zero.get();
    }

    /**
     * Reads an array from its text, as the JDBC driver fails on one with a NaN.
     * An array in the array is null, as it is with Debezium.
     */
    private static List<Object> elements(Numeric element, Array array) {
        String text = array.toString();
        List<Object> elements = new ArrayList<>();
        boolean unwritable = false;
        int depth = 0;
        // An array that does not start at 1 says so first: [0:1]={1,2}.
        int start = text.indexOf('{') + 1;
        for (int i = start; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}' && depth > 0) {
                depth--;
            } else if (depth == 0 && (c == ',' || c == '}')) {
                String number = text.substring(start, i);
                start = i + 1;
                if (number.isEmpty()) {
                    continue;
                }
                Object converted = number.equals("NULL") || number.startsWith("{") ? null : element.convert(number);
                unwritable |= converted instanceof Unwritable;
                elements.add(converted);
            }
        }
        return unwritable ? new Unwritable.Elements(elements, element.column.name()) : elements;
    }

    /** Writes the numbers of a column. */
    private static final class Numeric {
        private final RelationalColumn column;

        /**
         * Debezium goes on to change it, as to make it optional, and compares
         * the values' schema with what it made of it.
         */
        private final SchemaBuilder builder;

        private Schema built;

        Numeric(RelationalColumn column, SchemaBuilder builder) {
            this.column = column;
            this.builder = builder;
        }

        private Schema schema() {
            if (built == null) {
                built = builder.build();
            }
            return built;
        }

        Object convert(Object value) {
            if (value instanceof SpecialValueDecimal decimal) {
                return decimal.getDecimalValue().map(this::write).orElseGet(this::unwritable);
            }
            if (value instanceof BigDecimal decimal) {
                return write(decimal);
            }
            if (value instanceof String text) {
                return switch (text) {
                    case "NaN", "Infinity", "-Infinity" -> unwritable();
                    default -> write(new BigDecimal(text));
                };
            }
            throw unknown(column, value);
        }

        private Object unwritable() {
            return variableScale(column)
                    ? new Unwritable.VariableScaleNumber(schema(), column.name())
                    : new Unwritable.Number(column.name());
        }

        /** As Debezium's PostgresValueConverter.convertDecimal does. */
        Object write(BigDecimal number) {
            int scale = column.scale().orElse(number.scale());
            BigDecimal scaled = scale > number.scale() ? number.setScale(scale) : number;
            if (!variableScale(column)) {
                return scaled;
            }
            scaled = scaled.stripTrailingZeros();
            return VariableScaleDecimal.fromLogical(schema(), scaled.scale() < 0 ? scaled.setScale(0) : scaled);
        }
    }
}
