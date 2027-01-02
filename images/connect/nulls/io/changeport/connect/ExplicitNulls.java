package io.changeport.connect;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;

/**
 * Has a table's nulls written as nulls. A Struct gives a field's default in
 * place of its null, which Apicurio's converter would write; it has a switch
 * against that, ignoreDefaultForNullables, but no setting for it. Only the
 * table's columns are changed, as consumers may rely on the defaults of
 * Debezium's own fields, such as its source block's snapshot.
 */
public class ExplicitNulls<R extends ConnectRecord<R>> implements Transformation<R> {
    private static final List<String> ROWS = List.of("before", "after");

    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public R apply(R record) {
        if (record.value() instanceof Struct change) {
            for (String side : ROWS) {
                Field field = change.schema().field(side);
                if (field != null && change.get(field) instanceof Struct row && hidesNull(row)) {
                    change.put(field, new Row(row));
                }
            }
        }
        return record;
    }

    private static boolean hidesNull(Struct row) {
        if (row instanceof Row) {
            return false;
        }
        for (Field field : row.schema().fields()) {
            if (field.schema().isOptional() && field.schema().defaultValue() != null && row.getWithoutDefault(field.name()) == null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void close() {}

    /**
     * A row that gives a null as it is, in the columns that may be null. In
     * another, Kafka Connect takes the default for a value the row lacks.
     */
    private static final class Row extends Struct {
        Row(Struct row) {
            super(row.schema());
            for (Field field : row.schema().fields()) {
                Object value = row.getWithoutDefault(field.name());
                if (value != null) {
                    put(field, value);
                }
            }
        }

        @Override
        public Object get(Field field) {
            return field.schema().isOptional() ? getWithoutDefault(field.name()) : super.get(field);
        }
    }
}
