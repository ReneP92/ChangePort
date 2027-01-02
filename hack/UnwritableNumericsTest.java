import io.changeport.connect.NumericConverter;
import io.changeport.connect.UnwritableNumerics;
import io.debezium.connector.postgresql.UnchangedToastedReplicationMessageColumn;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Array;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.TreeSet;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

/**
 * Converts numerics as Debezium does, with the image's own classes, and takes
 * those that cannot be written out of its records. Run by
 * hack/connect-image-test.sh.
 */
public class UnwritableNumericsTest {
    private static final int NUMERIC = 1700;
    private static final int NUMERIC_ARRAY = 1231;
    private static final int NO_PRECISION = 131089;
    private static final List<SpecialValueDecimal> SPECIAL =
            List.of(SpecialValueDecimal.NOT_A_NUMBER, SpecialValueDecimal.POSITIVE_INF, SpecialValueDecimal.NEGATIVE_INF);

    private static final Schema SOURCE = SchemaBuilder.struct().name("source")
            .field("name", Schema.STRING_SCHEMA).field("schema", Schema.STRING_SCHEMA).field("table", Schema.STRING_SCHEMA).build();

    public static void main(String[] args) {
        writesNumbersAsDebeziumDoes();
        writesArraysAsDebeziumDoes();
        leavesOtherTypesToDebezium();
        writesWhatPostgresDidNotSendAsMissing();
        nullsAValue();
        keepsAnElementsNeighbors();
        leavesOutARowWithoutItsKey();
        neverTakesAKeyForAnother();
        followsAColumnToAnotherType();
        keepsAnUnsentDefaultBesideANumber();
        neverReadsAsTheDefault(args[0]);
        reportsTheColumnsNameInPostgres();
        reportsOnlyWhatArrives();
        passesOtherRecords();
        System.exit(0);
    }

    private static void writesNumbersAsDebeziumDoes() {
        Column fixed = new Column("n", NUMERIC, 12, 2, false, null);
        same("the schema of numeric(12,2)", fixed.schema(),
                Decimal.builder(2).parameter("connect.decimal.precision", "12").build());
        same("1.5 in numeric(12,2)", fixed.convert(number("1.5")), new BigDecimal("1.50"));
        same("a missing numeric(12,2)", fixed.convert(null), new BigDecimal("0.00"));
        same("a missing numeric(12,2) with a default", new Column("n", NUMERIC, 12, 2, false, new BigDecimal("7.00")).convert(null),
                new BigDecimal("7.00"));
        same("a null", new Column("n", NUMERIC, 12, 2, true, new BigDecimal("7.00")).convert(null), null);

        Column any = new Column("n", NUMERIC, NO_PRECISION, 0, false, null);
        same("the schema of numeric", any.schema(), VariableScaleDecimal.builder().build());
        same("1.500 in numeric", any.convert(number("1.500")), VariableScaleDecimal.fromLogical(any.schema(), new BigDecimal("1.5")));
        same("1200 in numeric", any.convert(number("1200")), VariableScaleDecimal.fromLogical(any.schema(), new BigDecimal("1200")));
        System.out.println("Numbers are written as Debezium writes them");
    }

    private static void writesArraysAsDebeziumDoes() {
        Column column = new Column("n", NUMERIC_ARRAY, 6, 2, false, null);
        same("the schema of numeric(6,2)[]", column.schema(),
                SchemaBuilder.array(Decimal.builder(2).parameter("connect.decimal.precision", "6").optional().build()).build());
        same("an array", column.convert(array("{1,NULL,-2.5}")), Arrays.asList(new BigDecimal("1.00"), null, new BigDecimal("-2.50")));
        same("an empty array", column.convert(array("{}")), List.of());
        same("an array from 0", column.convert(array("[0:1]={1,2}")), List.of(new BigDecimal("1.00"), new BigDecimal("2.00")));
        same("an array of arrays", column.convert(array("{{1,2},{3,NaN}}")), Arrays.asList(null, null));
        System.out.println("Arrays are written as Debezium writes them");
    }

    private static void leavesOtherTypesToDebezium() {
        check(new Column("n", 701, 17, 17, false, null).converter == null, "the converter takes a double precision");
        System.out.println("Other types are left to Debezium");
    }

    private static void writesWhatPostgresDidNotSendAsMissing() {
        Object unsent = UnchangedToastedReplicationMessageColumn.UNCHANGED_TOAST_VALUE;
        for (int type : List.of(NUMERIC, NUMERIC_ARRAY)) {
            Column required = new Column("n", type, NO_PRECISION, 0, false, null);
            same("a large value left as it was", new Column("n", type, NO_PRECISION, 0, true, null).convert(unsent), null);
            same("a large value of a NOT NULL column left as it was", required.convert(unsent), required.convert(null));
            try {
                required.convert(new Object());
            } catch (ConnectException e) {
                continue;
            }
            check(false, "a value of an unknown kind becomes another one");
        }
        System.out.println("A large value that an update left as it was is written as a missing one");
    }

    private static void nullsAValue() {
        for (int precision : List.of(12, NO_PRECISION)) {
            int scale = precision == 12 ? 2 : 0;
            Column required = new Column("n", NUMERIC, precision, scale, false, null);
            Column optional = new Column("n", NUMERIC, precision, scale, true, null);
            for (SpecialValueDecimal special : SPECIAL) {
                Table table = new Table("t" + precision, required);
                var transform = new UnwritableNumerics<SourceRecord>();

                SourceRecord before = table.change(1, null, required.convert(number("1")));
                check(transform.apply(before) == before, "a record before the first NaN is not passed as it is");

                Struct first = (Struct) transform.apply(table.change(2, null, required.convert(special))).value();
                same(special + " in a NOT NULL column", first.getStruct("after").getWithoutDefault("n"), null);
                first.validate();
                relaxedOnly(table, first.schema());

                Struct next = (Struct) transform.apply(table.change(2, required.convert(special), required.convert(number("3")))).value();
                next.validate();
                check(next.schema() == first.schema(), "the schema changes with every record");
                same("the value before", next.getStruct("before").getWithoutDefault("n"), null);
                check(next.getStruct("after").get("n") != null, "a number after a NaN is lost");

                Table other = new Table("other", required);
                SourceRecord elsewhere = other.change(1, null, required.convert(number("1")));
                check(transform.apply(elsewhere) == elsewhere, "another table's record changes");

                Table nullable = new Table("nullable", optional);
                Struct kept = (Struct) transform.apply(nullable.change(1, null, optional.convert(special))).value();
                same(special + " in a nullable column", kept.getStruct("after").getWithoutDefault("n"), null);
                check(kept.schema() == nullable.envelope, "a nullable column's schema changes");
            }
        }

        Column defaulted = new Column("n", NUMERIC, 12, 2, true, new BigDecimal("7.00"));
        Table table = new Table("defaulted", defaulted);
        Struct written = (Struct) new UnwritableNumerics<SourceRecord>()
                .apply(table.change(1, null, defaulted.convert(SpecialValueDecimal.NOT_A_NUMBER))).value();
        same("NaN in a nullable column with a default", written.getStruct("after").getWithoutDefault("n"), null);
        check(written.schema() == table.envelope, "the schema of a nullable column with a default changes");
        Column required = new Column("n", NUMERIC, 12, 2, false, new BigDecimal("7.00"));
        written = (Struct) new UnwritableNumerics<SourceRecord>()
                .apply(new Table("required", required).change(1, null, required.convert(SpecialValueDecimal.NOT_A_NUMBER))).value();
        same("NaN in a NOT NULL column with a default", written.getStruct("after").get("n"), null);

        try {
            Decimal.fromLogical(Decimal.schema(2), (BigDecimal) new Column("n", NUMERIC, 12, 2, false, null).convert(SpecialValueDecimal.NOT_A_NUMBER));
            check(false, "a NaN is written as a number without the transform");
        } catch (org.apache.kafka.connect.errors.DataException e) {
            System.out.println("NaN and the infinities become null, in the tables that have them: " + reported("t12"));
        }
        same("what is reported", reported("t12"), "[n value]");
    }

    private static void relaxedOnly(Table table, Schema written) {
        for (Field field : table.envelope.fields()) {
            Schema now = written.field(field.name()).schema();
            if (!field.name().equals("before") && !field.name().equals("after")) {
                same("the schema of " + field.name(), now, field.schema());
                continue;
            }
            same("the name of " + field.name(), now.name(), field.schema().name());
            same("the key in " + field.name(), now.field("id"), field.schema().field("id"));
            Schema column = now.field("n").schema();
            check(column.isOptional() && column.defaultValue() == null, "the column may not be null");
            same("the column's name", column.name(), field.schema().field("n").schema().name());
            same("the column's parameters", column.parameters(), field.schema().field("n").schema().parameters());
        }
        same("the envelope's name", written.name(), table.envelope.name());
        same("the envelope's version", written.version(), table.envelope.version());
    }

    private static void keepsAnElementsNeighbors() {
        Column column = new Column("n", NUMERIC_ARRAY, 6, 2, false, null);
        Table table = new Table("arrays", column);
        Struct written = (Struct) new UnwritableNumerics<SourceRecord>()
                .apply(table.change(1, null, column.convert(array("{1,NaN,Infinity,-Infinity,2}")))).value();
        written.validate();
        check(written.schema() == table.envelope, "an array's schema changes");
        same("an array with a NaN", written.getStruct("after").get("n"),
                Arrays.asList(new BigDecimal("1.00"), null, null, null, new BigDecimal("2.00")));
        same("what is reported", reported("arrays"), "[n value]");
        System.out.println("A NaN in an array leaves the other elements");
    }

    private static void leavesOutARowWithoutItsKey() {
        for (int precision : List.of(12, NO_PRECISION)) {
            Column key = new Column("k", NUMERIC, precision, precision == 12 ? 2 : 0, false, null);
            Table table = new Table("keyed" + precision, key);
            var transform = new UnwritableNumerics<SourceRecord>();
            Object nan = key.convert(SpecialValueDecimal.NOT_A_NUMBER);
            SourceRecord change = table.change(1, null, nan);
            Schema keySchema = SchemaBuilder.struct().field("k", key.schema()).build();
            Struct unwritable = new Struct(keySchema).put("k", nan);
            check(transform.apply(change.newRecord("t", 0, keySchema, unwritable, change.valueSchema(), change.value(), 0L)) == null,
                    "a row with a NaN in its key is written");
            check(transform.apply(change.newRecord("t", 0, keySchema, unwritable, null, null, 0L)) == null,
                    "a tombstone with a NaN in its key is written");
            same("what is reported", reported("keyed" + precision), "[k row]");

            Struct writable = new Struct(keySchema).put("k", key.convert(number("1")));
            SourceRecord next = change.newRecord("t", 0, keySchema, writable, null, null, 0L);
            check(transform.apply(next) == next, "the next row is not passed as it is");
        }
        System.out.println("A row with a NaN in its key is left out");
    }

    /** Debezium holds a chunk of a table's copy in a map by key, so a NaN must not replace another row. */
    private static void neverTakesAKeyForAnother() {
        for (int precision : List.of(12, NO_PRECISION)) {
            Column key = new Column("k", NUMERIC, precision, precision == 12 ? 2 : 0, false, null);
            Schema schema = SchemaBuilder.struct().field("k", key.schema()).build();
            for (String number : List.of("0", "1", "-1")) {
                var window = new java.util.LinkedHashMap<Struct, String>();
                window.put(new Struct(schema).put("k", key.convert(number(number))), number);
                for (SpecialValueDecimal special : SPECIAL) {
                    window.put(new Struct(schema).put("k", key.convert(special)), special.toString());
                }
                check(window.containsValue(number), "a NaN takes the place of the row " + number);
                for (SpecialValueDecimal special : SPECIAL) {
                    window.remove(new Struct(schema).put("k", key.convert(special)));
                }
                check(window.containsValue(number), "a change to a NaN's row removes the row " + number);
            }
        }
        System.out.println("A NaN is no other row's key");
    }

    private static void followsAColumnToAnotherType() {
        var transform = new UnwritableNumerics<SourceRecord>();
        Column number = new Column("n", NUMERIC, 12, 2, false, null);
        transform.apply(new Table("altered", number).change(1, null, number.convert(SpecialValueDecimal.NOT_A_NUMBER)));
        Column numbers = new Column("n", NUMERIC_ARRAY, 6, 2, false, null);
        Table altered = new Table("altered", numbers);
        Struct written = (Struct) transform.apply(altered.change(2, null, numbers.convert(array("{1}")))).value();
        written.validate();
        same("the array a number became", written.getStruct("after").get("n"), List.of(new BigDecimal("1.00")));
        check(!written.schema().field("after").schema().field("n").schema().isOptional(), "a column that is no number any more may be null");
        System.out.println("A column that becomes another type is that type");
    }

    /** Debezium leaves a NOT NULL column with a default unset when it does not have the value. */
    private static void keepsAnUnsentDefaultBesideANumber() {
        Column number = new Column("n", NUMERIC, 12, 2, false, null);
        Schema row = SchemaBuilder.struct().name("unsent.Value").optional().field("n", number.schema())
                .field("unsent", SchemaBuilder.string().defaultValue("kept").build()).build();
        Schema envelope = SchemaBuilder.struct().name("unsent.Envelope")
                .field("before", row).field("after", row).field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        Struct change = new Struct(envelope).put("op", "u")
                .put("source", new Struct(SOURCE).put("name", "shop").put("schema", "public").put("table", "unsent"))
                .put("after", new Struct(row).put("n", number.convert(SpecialValueDecimal.NOT_A_NUMBER)));
        Struct written = (Struct) new UnwritableNumerics<SourceRecord>()
                .apply(new SourceRecord(Map.of(), Map.of(), "unsent", 0, envelope, change)).value();
        written.validate();
        same("the NaN", written.getStruct("after").get("n"), null);
        same("the column beside it", written.getStruct("after").get("unsent"), "kept");
        System.out.println("A column that Debezium does not have beside a NaN keeps its default");
    }

    /** With the connector's transforms in their order, as Struct.get is what the converter reads a value with. */
    private static void neverReadsAsTheDefault(String transforms) {
        Column column = new Column("n", NUMERIC, 12, 2, true, new BigDecimal("7.00"));
        SourceRecord record = new Table("chained", column).change(1, null, column.convert(SpecialValueDecimal.NOT_A_NUMBER));
        for (String type : transforms.split(",")) {
            record = transform(type).apply(record);
        }
        same("NaN in a nullable column with a default, once transformed", ((Struct) record.value()).getStruct("after").get("n"), null);
        System.out.println("A NaN is never read as the column's default");
    }

    @SuppressWarnings("unchecked")
    private static Transformation<SourceRecord> transform(String type) {
        try {
            return (Transformation<SourceRecord>) Class.forName(type).getConstructor().newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void reportsTheColumnsNameInPostgres() {
        Column column = new Column("Total Price", NUMERIC, 12, 2, false, null);
        Table table = new Table("named", column, "Total_Price");
        Struct written = (Struct) new UnwritableNumerics<SourceRecord>()
                .apply(table.change(1, null, column.convert(SpecialValueDecimal.NOT_A_NUMBER))).value();
        same("the field", written.getStruct("after").get("Total_Price"), null);
        same("what is reported", reported("named"), "[Total Price value]");
        System.out.println("The column is reported by its name in Postgres");
    }

    /** Replacing a NaN, or deleting its row, has the old one in the change, which is no new one. */
    private static void reportsOnlyWhatArrives() {
        var transform = new UnwritableNumerics<SourceRecord>();
        Column column = new Column("n", NUMERIC, 12, 2, false, null);
        Object nan = column.convert(SpecialValueDecimal.NOT_A_NUMBER);
        Table replaced = new Table("replaced", column);
        Struct written = (Struct) transform.apply(replaced.change(1, nan, column.convert(number("1")))).value();
        written.validate();
        same("the value before", written.getStruct("before").getWithoutDefault("n"), null);
        same("what is reported of a NaN replaced", reported("replaced"), "[]");

        Table deleted = new Table("deleted", column);
        SourceRecord change = deleted.change(1, nan, nan);
        ((Struct) change.value()).put("after", null).put("op", "d");
        Schema keySchema = SchemaBuilder.struct().field("n", column.schema()).build();
        check(transform.apply(change.newRecord("deleted", 0, keySchema, new Struct(keySchema).put("n", nan), change.valueSchema(), change.value(), 0L)) == null,
                "the delete of a row with a NaN in its key is written");
        same("what is reported of a row deleted", reported("deleted"), "[]");
        System.out.println("Cleaning up is not reported");
    }

    private static void passesOtherRecords() {
        var transform = new UnwritableNumerics<SourceRecord>();
        Schema heartbeat = SchemaBuilder.struct().field("ts_ms", Schema.INT64_SCHEMA).build();
        SourceRecord beat = new SourceRecord(Map.of(), Map.of(), "heartbeat", 0, heartbeat, new Struct(heartbeat).put("ts_ms", 1L),
                heartbeat, new Struct(heartbeat).put("ts_ms", 1L));
        check(transform.apply(beat) == beat, "a heartbeat changes");
        Table table = new Table("truncated", new Column("n", NUMERIC, 12, 2, false, null));
        Struct truncate = new Struct(table.envelope).put("op", "t").put("source", table.source());
        SourceRecord truncated = new SourceRecord(Map.of(), Map.of(), "truncated", 0, null, null, table.envelope, truncate);
        check(transform.apply(truncated) == truncated, "a truncate changes");
        System.out.println("Heartbeats and truncates pass");
    }

    /** The columns reported of a table, each with what was left out. */
    private static String reported(String table) {
        try {
            var names = ManagementFactory.getPlatformMBeanServer().queryNames(
                    new javax.management.ObjectName("changeport.connect:type=unwritable-numerics,table=\"" + table + "\",*"), null);
            var columns = new TreeSet<String>();
            for (var name : names) {
                long seen = (Long) ManagementFactory.getPlatformMBeanServer().getAttribute(name, "LastSeenSeconds");
                check(Math.abs(System.currentTimeMillis() / 1000 - seen) < 60, name + " was last seen at " + seen);
                columns.add(javax.management.ObjectName.unquote(name.getKeyProperty("column")) + " " + name.getKeyProperty("lost"));
            }
            return columns.toString();
        } catch (javax.management.JMException e) {
            throw new IllegalStateException(e);
        }
    }

    private static SpecialValueDecimal number(String number) {
        return new SpecialValueDecimal(new BigDecimal(number));
    }

    private static Array array(String text) {
        return (Array) Proxy.newProxyInstance(UnwritableNumericsTest.class.getClassLoader(), new Class<?>[] {Array.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("toString")) {
                        return text;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static void same(String what, Object got, Object want) {
        check(Objects.equals(got, want), what + " is " + got + ", not " + want);
    }

    private static void check(boolean ok, String problem) {
        if (!ok) {
            System.err.println(problem);
            System.exit(1);
        }
    }

    /** A table with a key and the column, in messages as Debezium's. */
    private static final class Table {
        final String name;
        /** The column's field, whose name may differ from its. */
        final String field;
        final Schema row;
        final Schema envelope;

        Table(String name, Column column) {
            this(name, column, column.name);
        }

        Table(String name, Column column, String field) {
            this.name = name;
            this.field = field;
            row = SchemaBuilder.struct().name(name + ".Value").optional()
                    .field("id", Schema.INT64_SCHEMA).field(field, column.schema()).build();
            envelope = SchemaBuilder.struct().name(name + ".Envelope").version(2)
                    .field("before", row).field("after", row).field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();
        }

        Struct source() {
            return new Struct(SOURCE).put("name", "shop").put("schema", "public").put("table", name);
        }

        SourceRecord change(long id, Object before, Object after) {
            Struct change = new Struct(envelope).put("source", source()).put("op", before == null ? "c" : "u")
                    .put("after", new Struct(row).put("id", id).put(field, after));
            if (before != null) {
                change.put("before", new Struct(row).put("id", id).put(field, before));
            }
            Schema key = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();
            return new SourceRecord(Map.of(), Map.of(), name, 0, key, new Struct(key).put("id", id), envelope, change);
        }
    }

    /** A column as Debezium shows it to a converter, and what that registers for it. */
    private static final class Column implements RelationalColumn {
        final String name;
        private final int type;
        private final int length;
        private final int scale;
        private final boolean optional;
        private final Object defaultValue;
        private SchemaBuilder builder;
        private Schema schema;
        CustomConverter.Converter converter;

        Column(String name, int type, int length, int scale, boolean optional, Object defaultValue) {
            this.name = name;
            this.type = type;
            this.length = length;
            this.scale = scale;
            this.optional = optional;
            this.defaultValue = defaultValue;
            new NumericConverter().converterFor(this, (schema, converter) -> {
                this.builder = schema;
                this.converter = converter;
            });
            if (builder == null) {
                return;
            }
            // As Debezium's TableSchemaBuilder goes on with a column's schema.
            if (optional) {
                builder.optional();
            }
            if (defaultValue != null) {
                builder.defaultValue(defaultValue);
            }
            schema = builder.build();
        }

        Schema schema() {
            return schema;
        }

        Object convert(Object value) {
            return converter.convert(value);
        }

        @Override
        public int jdbcType() {
            return type == NUMERIC ? java.sql.Types.NUMERIC : java.sql.Types.ARRAY;
        }

        @Override
        public int nativeType() {
            return type;
        }

        @Override
        public String typeName() {
            return type == NUMERIC ? "numeric" : "_numeric";
        }

        @Override
        public String typeExpression() {
            return typeName();
        }

        @Override
        public OptionalInt length() {
            return OptionalInt.of(length);
        }

        @Override
        public OptionalInt scale() {
            return OptionalInt.of(scale);
        }

        @Override
        public boolean isOptional() {
            return optional;
        }

        @Override
        public Object defaultValue() {
            return defaultValue;
        }

        @Override
        public boolean hasDefaultValue() {
            return defaultValue != null;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public String dataCollection() {
            return "public.t";
        }
    }
}
