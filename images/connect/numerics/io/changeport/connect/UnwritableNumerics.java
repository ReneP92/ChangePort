package io.changeport.connect;

import io.debezium.data.VariableScaleDecimal;
import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import javax.management.JMException;
import javax.management.ObjectName;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.transforms.Transformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Takes the numbers that cannot be written (see {@link NumericConverter}) out
 * of a source's records. In a column, null takes its place; a column that may
 * not be null becomes one that may, and has no default, in the schema of its
 * table's messages from then on, until the task starts again. Other tables'
 * schemas stay as they are. A row with one in its key is left out, as nothing
 * tells it apart without. ExplicitNulls has to follow, which keeps the
 * null from being read as the column's default.
 *
 * <p>When a row last arrived with one in each column is a metric, which an
 * alert and the console tell the customer from.
 */
public class UnwritableNumerics<R extends ConnectRecord<R>> implements Transformation<R> {
    private static final Logger LOG = LoggerFactory.getLogger(UnwritableNumerics.class);

    private final Map<String, Relaxed> tables = new HashMap<>();

    private final Map<List<String>, LastSeen> seen = new HashMap<>();

    @Override
    public void configure(Map<String, ?> configs) {}

    @Override
    public ConfigDef config() {
        return new ConfigDef();
    }

    @Override
    public R apply(R record) {
        Struct change = record.value() instanceof Struct value && value.schema().field("after") != null ? value : null;
        if (record.key() instanceof Struct key) {
            boolean unwritable = false;
            for (Field field : key.schema().fields()) {
                if (key.getWithoutDefault(field.name()) instanceof Unwritable number) {
                    unwritable = true;
                    if (change != null && change.getStruct("after") != null) {
                        report(change, number, "row");
                    }
                }
            }
            if (unwritable) {
                return null;
            }
        }
        if (change == null) {
            return record;
        }
        take(record.topic(), change.getStruct("before"), number -> { });
        take(record.topic(), change.getStruct("after"), number -> report(change, number, "value"));
        Relaxed table = tables.get(record.topic());
        if (table == null) {
            return record;
        }
        Struct written = table.write(change);
        return record.newRecord(record.topic(), record.kafkaPartition(), record.keySchema(), record.key(),
                written.schema(), written, record.timestamp());
    }

    private void take(String topic, Struct row, Consumer<Unwritable> taken) {
        if (row == null) {
            return;
        }
        for (Field field : row.schema().fields()) {
            Object value = row.getWithoutDefault(field.name());
            if (!(value instanceof Unwritable number)) {
                continue;
            }
            taken.accept(number);
            if (number instanceof Unwritable.Elements elements) {
                row.put(field, elements.written());
            } else if (!field.schema().isOptional()) {
                tables.computeIfAbsent(topic, t -> new Relaxed()).add(field.name());
            } else {
                row.put(field, null);
            }
        }
    }

    private void report(Struct change, Unwritable number, String lost) {
        Struct source = change.getStruct("source");
        List<String> column = List.of(source.getString("name"), source.getString("schema"), source.getString("table"), number.column(), lost);
        seen.computeIfAbsent(column, LastSeen::register).now();
    }

    @Override
    public void close() {}

    /** The schema of a table's messages in which some columns may be null. */
    private static final class Relaxed {
        private final Set<String> columns = new HashSet<>();
        private Schema from;
        private Schema row;
        private Schema change;

        void add(String column) {
            if (columns.add(column)) {
                from = null;
            }
        }

        Struct write(Struct original) {
            if (!original.schema().equals(from)) {
                from = original.schema();
                row = copy(from.field("after").schema(), columns, null);
                change = copy(from, Set.of(), row);
            } else {
                // Comparing a schema with itself is quick, with its equal is not.
                from = original.schema();
            }
            Struct written = new Struct(change);
            for (Field field : from.fields()) {
                Object value = original.getWithoutDefault(field.name());
                written.put(field.name(), value != null && isRow(field) ? writeRow((Struct) value) : value);
            }
            return written;
        }

        private Struct writeRow(Struct original) {
            Struct written = new Struct(row);
            for (Field field : row.fields()) {
                Object value = original.getWithoutDefault(field.name());
                // Not put as null, which a column that only has a default refuses.
                if (value == null || value instanceof Unwritable) {
                    continue;
                }
                if (columns.contains(field.name()) && value instanceof Struct number) {
                    Struct copied = new Struct(field.schema());
                    number.schema().fields().forEach(part -> copied.put(part.name(), number.get(part)));
                    value = copied;
                }
                written.put(field, value);
            }
            return written;
        }

        private static boolean isRow(Field field) {
            return field.name().equals("before") || field.name().equals("after");
        }

        /** A column that had one may have become another type since. */
        private static boolean isNumber(Schema schema) {
            return Decimal.LOGICAL_NAME.equals(schema.name()) || VariableScaleDecimal.LOGICAL_NAME.equals(schema.name());
        }

        private static Schema copy(Schema struct, Set<String> columns, Schema row) {
            SchemaBuilder builder = describe(SchemaBuilder.struct(), struct);
            if (struct.isOptional()) {
                builder.optional();
            }
            for (Field field : struct.fields()) {
                Schema schema = field.schema();
                if (row != null && isRow(field)) {
                    schema = row;
                } else if (columns.contains(field.name()) && isNumber(schema)) {
                    schema = relax(schema);
                }
                builder.field(field.name(), schema);
            }
            return builder.build();
        }

        private static Schema relax(Schema schema) {
            SchemaBuilder builder = describe(new SchemaBuilder(schema.type()), schema).optional();
            if (schema.type() == Schema.Type.STRUCT) {
                schema.fields().forEach(field -> builder.field(field.name(), field.schema()));
            }
            return builder.build();
        }

        private static SchemaBuilder describe(SchemaBuilder builder, Schema schema) {
            builder.name(schema.name()).doc(schema.doc());
            if (schema.version() != null) {
                builder.version(schema.version());
            }
            if (schema.parameters() != null) {
                builder.parameters(schema.parameters());
            }
            return builder;
        }
    }

    /** What the metric's management bean offers. */
    public interface LastSeenMBean {
        /** In seconds since 1970. */
        long getLastSeenSeconds();
    }

    /** When a column last had a number that could not be written. */
    public static final class LastSeen implements LastSeenMBean {
        private volatile long seconds;

        private static LastSeen register(List<String> column) {
            LOG.warn("Source {} has a number in column {} of table {}.{} that is NaN or infinite, which cannot be written; the {} is left out",
                    column.get(0), column.get(3), column.get(1), column.get(2), column.get(4));
            LastSeen seen = new LastSeen();
            try {
                ObjectName name = new ObjectName("changeport.connect:type=unwritable-numerics"
                        + ",source=" + ObjectName.quote(column.get(0)) + ",schema=" + ObjectName.quote(column.get(1))
                        + ",table=" + ObjectName.quote(column.get(2)) + ",column=" + ObjectName.quote(column.get(3))
                        + ",lost=" + column.get(4));
                var beans = ManagementFactory.getPlatformMBeanServer();
                // One of the task before it started again.
                if (beans.isRegistered(name)) {
                    beans.unregisterMBean(name);
                }
                beans.registerMBean(seen, name);
            } catch (JMException e) {
                throw new ConnectException("cannot report a number that cannot be written", e);
            }
            return seen;
        }

        private void now() {
            seconds = System.currentTimeMillis() / 1000;
        }

        @Override
        public long getLastSeenSeconds() {
            return seconds;
        }
    }
}
