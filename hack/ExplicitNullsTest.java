import io.apicurio.registry.utils.converter.avro.AvroData;
import io.changeport.connect.ExplicitNulls;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Checks that ExplicitNulls (images/connect/nulls) has Apicurio's converter
 * write the nulls of a table's columns as nulls, whatever their defaults, and
 * changes nothing else. hack/connect-image-test.sh runs it with the classes
 * of the Connect image.
 */
public class ExplicitNullsTest {
    private static final Map<String, Schema> COLUMNS = new LinkedHashMap<>();

    static {
        COLUMNS.put("number", SchemaBuilder.int32().optional().defaultValue(1).build());
        COLUMNS.put("text", SchemaBuilder.string().optional().defaultValue("new").build());
        COLUMNS.put("flag", SchemaBuilder.bool().optional().defaultValue(true).build());
        COLUMNS.put("time", SchemaBuilder.string().name("io.debezium.time.ZonedTimestamp").version(1).optional()
                .defaultValue("2026-01-01T00:00:00.000000Z").build());
        COLUMNS.put("price", Decimal.builder(2).optional().defaultValue(new BigDecimal("7.00")).build());
        COLUMNS.put("tags", SchemaBuilder.array(Schema.OPTIONAL_STRING_SCHEMA).optional().defaultValue(List.of("a")).build());
        COLUMNS.put("plain", Schema.OPTIONAL_STRING_SCHEMA);
        // Connect takes the default for a value this lacks, and a null would stop the source.
        COLUMNS.put("required", SchemaBuilder.string().defaultValue("kept").build());
    }

    private static final Schema ROW = row();
    /** Debezium leaves out snapshot of a change that it streams, and consumers read its default. */
    private static final Schema SOURCE = SchemaBuilder.struct().name("Source").field("table", Schema.STRING_SCHEMA)
            .field("snapshot", SchemaBuilder.string().optional().defaultValue("false").build()).build();
    private static final Schema CHANGE = SchemaBuilder.struct().name("Envelope")
            .field("before", ROW).field("after", ROW).field("source", SOURCE).field("op", Schema.STRING_SCHEMA).build();

    private static final ExplicitNulls<SourceRecord> TRANSFORM = new ExplicitNulls<>();

    public static void main(String[] args) {
        Struct nulls = new Struct(ROW).put("id", 1L);
        Struct values = new Struct(ROW).put("id", 1L).put("number", 5).put("text", "x").put("flag", false)
                .put("time", "2027-01-01T00:00:00.000000Z").put("price", new BigDecimal("3.00")).put("tags", List.of("b")).put("plain", "y").put("required", "z");

        for (String side : List.of("before", "after")) {
            GenericRecord written = written(change(side, nulls));
            for (String column : COLUMNS.keySet()) {
                Object value = ((GenericRecord) written.get(side)).get(column);
                same("a null in " + column + " " + side, value, column.equals("required") ? "kept" : null);
            }
            same("the key " + side, ((GenericRecord) written.get(side)).get("id"), 1L);
            same("the source's snapshot", String.valueOf(((GenericRecord) written.get("source")).get("snapshot")), "false");
        }
        System.out.println("A null is written as null, not as the column's default");

        Struct some = new Struct(ROW).put("id", 2L).put("number", 5).put("price", new BigDecimal("3.00")).put("tags", List.of("b"));
        GenericRecord mixed = (GenericRecord) written(change("after", some)).get("after");
        same("a number beside a null", mixed.get("number"), 5);
        same("an array beside a null", String.valueOf(mixed.get("tags")), "[b]");
        same("the text beside them", mixed.get("text"), null);

        SourceRecord full = change("after", values);
        Object row = ((Struct) full.value()).get("after");
        check(TRANSFORM.apply(full) == full && ((Struct) full.value()).get("after") == row, "a row without nulls changes");
        check(TRANSFORM.apply(change("after", nulls)).valueSchema() == CHANGE, "the schema changes");
        System.out.println("Values and schemas stay as they are");

        Schema heartbeat = SchemaBuilder.struct().field("ts_ms", Schema.INT64_SCHEMA).build();
        for (SourceRecord other : List.of(
                new SourceRecord(Map.of(), Map.of(), "heartbeat", 0, heartbeat, new Struct(heartbeat).put("ts_ms", 1L)),
                new SourceRecord(Map.of(), Map.of(), "deleted", 0, null, null),
                new SourceRecord(Map.of(), Map.of(), "truncated", 0, CHANGE, envelope("t")))) {
            check(TRANSFORM.apply(other) == other, "the record of " + other.topic() + " changes");
        }
        System.out.println("Heartbeats, tombstones and truncates pass");
    }

    private static Schema row() {
        SchemaBuilder row = SchemaBuilder.struct().name("Value").optional().field("id", Schema.INT64_SCHEMA);
        COLUMNS.forEach(row::field);
        return row.build();
    }

    private static Struct envelope(String op) {
        return new Struct(CHANGE).put("source", new Struct(SOURCE).put("table", "t")).put("op", op);
    }

    private static SourceRecord change(String side, Struct row) {
        return new SourceRecord(Map.of(), Map.of(), "t", 0, CHANGE, envelope("u").put(side, row));
    }

    private static GenericRecord written(SourceRecord record) {
        SourceRecord transformed = TRANSFORM.apply(record);
        ((Struct) transformed.value()).validate();
        return (GenericRecord) new AvroData(10).fromConnectData(transformed.valueSchema(), transformed.value());
    }

    private static void same(String what, Object got, Object want) {
        check(Objects.equals(got, want), what + " is " + got + ", want " + want);
    }

    private static void check(boolean holds, String otherwise) {
        if (!holds) {
            throw new AssertionError(otherwise);
        }
    }
}
