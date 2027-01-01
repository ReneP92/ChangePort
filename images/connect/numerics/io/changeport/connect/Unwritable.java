package io.changeport.connect;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.DataException;

/**
 * Stands in a record for a numeric that Kafka Connect's decimals cannot hold,
 * from {@link NumericConverter}, which makes it, to {@link UnwritableNumerics},
 * which takes it out again. Debezium checks a field's value against its schema
 * in between, so it has to be of the class the schema asks for. It also tells
 * rows apart by their keys there, so it must equal no number.
 */
interface Unwritable {
    /** The column's name in Postgres, which its field's may differ from, as Avro allows fewer characters. */
    String column();

    /** In a numeric with a scale. It cannot be written, should it get past the transform. */
    final class Number extends BigDecimal implements Unwritable {
        private static final long serialVersionUID = 1L;

        /** Numbers of different scales are not equal, and no column has this one. */
        private static final int NO_COLUMNS_SCALE = Integer.MIN_VALUE;

        private final String column;

        Number(String column) {
            super(BigInteger.ZERO, NO_COLUMNS_SCALE);
            this.column = column;
        }

        @Override
        public String column() {
            return column;
        }

        @Override
        public BigInteger unscaledValue() {
            throw new DataException("a numeric that is not a number was not taken out of its record");
        }
    }

    /** In a numeric without one. Its required fields are not set, so it cannot be written either. */
    final class VariableScaleNumber extends Struct implements Unwritable {
        private final String column;

        VariableScaleNumber(Schema schema, String column) {
            super(schema);
            this.column = column;
        }

        @Override
        public String column() {
            return column;
        }

        @Override
        public void validate() {}
    }

    /** An array with some among its elements. */
    final class Elements extends ArrayList<Object> implements Unwritable {
        private static final long serialVersionUID = 1L;

        private final String column;

        Elements(List<Object> elements, String column) {
            super(elements);
            this.column = column;
        }

        @Override
        public String column() {
            return column;
        }

        /** The array with null in their place. */
        List<Object> written() {
            List<Object> written = new ArrayList<>(this);
            written.replaceAll(element -> element instanceof Unwritable ? null : element);
            return written;
        }
    }
}
