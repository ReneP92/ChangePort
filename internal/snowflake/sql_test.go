package snowflake

import (
	"crypto/x509"
	"encoding/base64"
	"net/netip"
	"strings"
	"testing"
)

func testNames(t *testing.T) Names {
	t.Helper()
	names, err := NamesFor("shop", "x1y2z3")
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestSetupSQL(t *testing.T) {
	key, _, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	public, err := PublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	// The public key is the base64 of its DER, which parses as the key.
	der, err := base64.StdEncoding.DecodeString(public)
	if err != nil {
		t.Fatal(err)
	}
	if parsed, err := x509.ParsePKIXPublicKey(der); err != nil || !key.PublicKey.Equal(parsed) {
		t.Fatalf("the public key does not parse back: %v", err)
	}
	place := Place{Database: "ANALYTICS", Schema: "SHOP", Warehouse: "CHANGEPORT_WH"}
	addresses := []netip.Prefix{netip.MustParsePrefix("203.0.113.7/32"), netip.MustParsePrefix("198.51.100.0/28")}
	script, err := SetupSQL(testNames(t), place, &key.PublicKey, addresses)
	if err != nil {
		t.Fatal(err)
	}
	want := `CREATE ROLE IF NOT EXISTS "CHANGEPORT_SHOP_X1Y2Z3";
GRANT ROLE "CHANGEPORT_SHOP_X1Y2Z3" TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE "CHANGEPORT_WH" TO ROLE "CHANGEPORT_SHOP_X1Y2Z3";
GRANT USAGE ON DATABASE "ANALYTICS" TO ROLE "CHANGEPORT_SHOP_X1Y2Z3";
CREATE SCHEMA IF NOT EXISTS "ANALYTICS"."SHOP";
GRANT USAGE, CREATE TABLE ON SCHEMA "ANALYTICS"."SHOP" TO ROLE "CHANGEPORT_SHOP_X1Y2Z3";
CREATE NETWORK POLICY IF NOT EXISTS "CHANGEPORT_SHOP_X1Y2Z3" ALLOWED_IP_LIST = ('203.0.113.7', '198.51.100.0/28');
ALTER NETWORK POLICY "CHANGEPORT_SHOP_X1Y2Z3" SET ALLOWED_IP_LIST = ('203.0.113.7', '198.51.100.0/28');
CREATE USER IF NOT EXISTS "CHANGEPORT_SHOP_X1Y2Z3" TYPE = SERVICE;
ALTER USER "CHANGEPORT_SHOP_X1Y2Z3" SET
  RSA_PUBLIC_KEY = '` + public + `'
  DEFAULT_ROLE = "CHANGEPORT_SHOP_X1Y2Z3"
  DEFAULT_WAREHOUSE = "CHANGEPORT_WH"
  NETWORK_POLICY = "CHANGEPORT_SHOP_X1Y2Z3";
GRANT ROLE "CHANGEPORT_SHOP_X1Y2Z3" TO USER "CHANGEPORT_SHOP_X1Y2Z3";
`
	if script.SQL != want {
		t.Errorf("setup SQL:\n%s\nwant:\n%s", script.SQL, want)
	}
	if strings.Contains(script.SQL, "PASSWORD") {
		t.Error("the setup SQL sets a password")
	}

	for name, bad := range map[string]func() error{
		"no addresses": func() error { _, err := SetupSQL(testNames(t), place, &key.PublicKey, nil); return err },
		"an IPv6 address": func() error {
			_, err := SetupSQL(testNames(t), place, &key.PublicKey, []netip.Prefix{netip.MustParsePrefix("2001:db8::1/128")})
			return err
		},
		"no key": func() error { _, err := SetupSQL(testNames(t), place, nil, addresses); return err },
		"a lowercase schema": func() error {
			_, err := SetupSQL(testNames(t), Place{Database: "ANALYTICS", Schema: "shop", Warehouse: "WH"}, &key.PublicKey, addresses)
			return err
		},
	} {
		if bad() == nil {
			t.Errorf("setup SQL with %s is no error", name)
		}
	}
}

func TestKeySQL(t *testing.T) {
	key, _, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	public, _ := PublicKey(&key.PublicKey)
	second, err := NewKeySQL(testNames(t), SecondKey, &key.PublicKey)
	if err != nil || second.SQL != `ALTER USER "CHANGEPORT_SHOP_X1Y2Z3" SET RSA_PUBLIC_KEY_2 = '`+public+"';\n" {
		t.Errorf("new key SQL %q, %v", second.SQL, err)
	}
	first, err := OldKeySQL(testNames(t), FirstKey)
	if err != nil || first.SQL != "ALTER USER \"CHANGEPORT_SHOP_X1Y2Z3\" UNSET RSA_PUBLIC_KEY;\n" {
		t.Errorf("old key SQL %q, %v", first.SQL, err)
	}
	if _, err := OldKeySQL(testNames(t), 3); err == nil {
		t.Error("a third key slot is no error")
	}
}

func TestCleanupSQL(t *testing.T) {
	script, err := CleanupSQL(testNames(t), Place{Database: "ANALYTICS", Schema: "SHOP", Warehouse: "CHANGEPORT_WH"}, []string{"ORDERS", "order-items"})
	if err != nil {
		t.Fatal(err)
	}
	want := `DROP USER IF EXISTS "CHANGEPORT_SHOP_X1Y2Z3";
DROP NETWORK POLICY IF EXISTS "CHANGEPORT_SHOP_X1Y2Z3";
DROP ROLE IF EXISTS "CHANGEPORT_SHOP_X1Y2Z3";
DROP TABLE IF EXISTS "ANALYTICS"."SHOP"."_CHANGEPORT_OFFSETS_SHOP_X1Y2Z3_` + TableKey("ORDERS") + `";
DROP TABLE IF EXISTS "ANALYTICS"."SHOP"."_CHANGEPORT_COUNTED_` + TableKey("ORDERS") + `";
DROP TABLE IF EXISTS "ANALYTICS"."SHOP"."_CHANGEPORT_OFFSETS_SHOP_X1Y2Z3_` + TableKey("order-items") + `";
DROP TABLE IF EXISTS "ANALYTICS"."SHOP"."_CHANGEPORT_COUNTED_` + TableKey("order-items") + `";
`
	if script.SQL != want {
		t.Errorf("cleanup SQL:\n%s\nwant:\n%s", script.SQL, want)
	}
	if steps := strings.Join(script.Steps, " "); !strings.Contains(steps, "stay in ANALYTICS.SHOP") || !strings.Contains(steps, "_CHANGEPORT_OFFSETS_SHOP_X1Y2Z3_") {
		t.Errorf("the steps %q", steps)
	}
}
