package snowflake

import (
	"strings"
	"testing"

	"github.com/ReneP92/changeport/internal/cdc"
)

func TestNamesFor(t *testing.T) {
	names, err := NamesFor("shop-prod", "x1y2z3")
	if err != nil {
		t.Fatal(err)
	}
	want := Names{
		Destination: "shop-prod", User: "CHANGEPORT_SHOP_PROD_X1Y2Z3", Role: "CHANGEPORT_SHOP_PROD_X1Y2Z3",
		NetworkPolicy: "CHANGEPORT_SHOP_PROD_X1Y2Z3", OffsetsPrefix: "_CHANGEPORT_OFFSETS_SHOP_PROD_X1Y2Z3_",
	}
	if names != want {
		t.Errorf("names %+v, want %+v", names, want)
	}
	for _, bad := range [][2]string{{"", "x1y2z3"}, {"Shop", "x1y2z3"}, {"shop-", "x1y2z3"}, {strings.Repeat("a", 41), "x1y2z3"}, {"shop", "X1Y2Z3"}, {"shop", "x1y2"}} {
		if _, err := NamesFor(bad[0], bad[1]); err == nil {
			t.Errorf("NamesFor(%q, %q) is no error", bad[0], bad[1])
		}
	}
	if id := NewID(); ValidateID(id) != nil {
		t.Errorf("a new ID %q is not valid", id)
	}
}

// Snowflake holds ORDERS and "orders" apart, and a topic's name may be as
// long as an identifier.
func TestOffsetsTables(t *testing.T) {
	names, err := NamesFor(strings.Repeat("a", MaxDestinationNameLength), "x1y2z3")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, table := range []string{"ORDERS", "orders", "ORDERS_V1", strings.Repeat("A", 200)} {
		name := names.OffsetsTable(table)
		if other, ok := seen[name]; ok {
			t.Errorf("%s and %s share the offsets table %s", table, other, name)
		}
		seen[name] = table
		if !strings.HasPrefix(name, names.OffsetsPrefix) || len(name) > maxIdentifierLength || !unquoted.MatchString(name) {
			t.Errorf("the offsets table of %s is %s", table, name)
		}
	}
	if got := testNames(t).OffsetsTable("ORDERS"); got != "_CHANGEPORT_OFFSETS_SHOP_X1Y2Z3_"+TableKey("ORDERS") {
		t.Errorf("the offsets table of ORDERS is %s", got)
	}
	if got := CountedTable("ORDERS"); got != "_CHANGEPORT_COUNTED_"+TableKey("ORDERS") {
		t.Errorf("the saved copy of ORDERS is %s", got)
	}
}

func TestNormalizeAccount(t *testing.T) {
	for input, want := range map[string]string{
		"SYPDVTT-YQB46600": "SYPDVTT-YQB46600",
		"sypdvtt.yqb46600": "SYPDVTT-YQB46600",
		"https://sypdvtt-yqb46600.snowflakecomputing.com/": "SYPDVTT-YQB46600",
		"acme-analytics_prod":                              "ACME-ANALYTICS_PROD",
	} {
		if got, err := NormalizeAccount(input); err != nil || got != want {
			t.Errorf("NormalizeAccount(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	// Spaces around it, as a paste may bring.
	if got, err := NormalizeAccount("  sypdvtt-yqb46600\n"); err != nil || got != "SYPDVTT-YQB46600" {
		t.Errorf("NormalizeAccount with spaces = %q, %v", got, err)
	}
	for _, bad := range []string{"", "xy12345", "xy12345.us-east-1", "xy12345.us-east-1.aws", "acme-", "acme corp-prod", "acme-prod;drop"} {
		if got, err := NormalizeAccount(bad); err == nil {
			t.Errorf("NormalizeAccount(%q) = %q, no error", bad, got)
		}
	}
}

func TestObjectName(t *testing.T) {
	for input, want := range map[string]string{"analytics": "ANALYTICS", "Raw_Data": "RAW_DATA", "_x$1": "_X$1"} {
		if got, err := ObjectName(input); err != nil || got != want {
			t.Errorf("ObjectName(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, bad := range []string{"", "1st", "my schema", `"quoted"`, "a.b", strings.Repeat("A", 256)} {
		if _, err := ObjectName(bad); err == nil {
			t.Errorf("ObjectName(%q) is no error", bad)
		}
	}
}

func TestWarehouseNames(t *testing.T) {
	for postgres, want := range map[string]string{
		"orders": "ORDERS", "Orders": "ORDERS", "order": "ORDER", "_x1$": "_X1$",
		"order-items": "order-items", "Über": "Über", "2fa": "2fa", "a b": "a b",
	} {
		if got := WarehouseName(postgres); got != want {
			t.Errorf("WarehouseName(%q) = %q, want %q", postgres, got, want)
		}
	}
	tables := []cdc.Table{
		{Schema: "public", Name: "orders"},
		{Schema: "app", Name: "Orders"},
		{Schema: "public", Name: "order-items"},
		{Schema: "public", Name: "_changeport_offsets"},
		{Schema: "public", Name: strings.Repeat("a", 256)},
	}
	names := TableNames(tables)
	if names[0].Name != "ORDERS" || names[0].Problem != "" || names[2].Name != "order-items" || names[2].Problem != "" {
		t.Errorf("the first and third tables: %+v, %+v", names[0], names[2])
	}
	for i, want := range map[int]string{1: "would be table public.orders's too", 3: "Changeport's own", 4: "longer than"} {
		if !strings.Contains(names[i].Problem, want) {
			t.Errorf("table %s: problem %q, want one with %q", tables[i], names[i].Problem, want)
		}
	}
}

func TestColumns(t *testing.T) {
	got, err := Columns([]string{"id", "Name", "order", "line-items"})
	if err != nil || strings.Join(got, ",") != "ID,NAME,ORDER,line-items" {
		t.Errorf("Columns = %v, %v", got, err)
	}
	if _, err := Columns([]string{"id", "ID"}); err == nil || !strings.Contains(err.Error(), "both be ID") {
		t.Errorf("columns id and ID: %v", err)
	}
	if _, err := Columns([]string{"_changeport_deleted"}); err == nil {
		t.Error("a column named _changeport_deleted is no error")
	}
}

func TestQuoting(t *testing.T) {
	if got := Identifier(`a"b`); got != `"a""b"` {
		t.Errorf("Identifier = %s", got)
	}
	if got := literal(`it's a \ back`); got != `'it''s a \\ back'` {
		t.Errorf("literal = %s", got)
	}
}
