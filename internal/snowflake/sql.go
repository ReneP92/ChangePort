package snowflake

import (
	"crypto/rsa"
	"errors"
	"fmt"
	"net/netip"
	"strings"
)

// Script is what the customer does to their Snowflake account for a step:
// the steps outside SQL first, then the SQL, which they run in a Snowsight
// worksheet.
type Script struct {
	// Steps are done outside SQL, before the SQL.
	Steps []string `json:"steps"`
	// SQL holds one statement per line or group of lines, each ending with
	// a semicolon.
	SQL string `json:"sql"`
}

// Place is where a destination's tables land, and the warehouse that loads
// them.
type Place struct {
	Database, Schema, Warehouse string
}

// Validate checks the place's names, as ObjectName returns them.
func (p Place) Validate() error {
	for _, object := range []struct{ what, name string }{{"database", p.Database}, {"schema", p.Schema}, {"warehouse", p.Warehouse}} {
		if name, err := ObjectName(object.name); err != nil || name != object.name {
			return fmt.Errorf("the %s %q is not a name as ObjectName returns it", object.what, object.name)
		}
	}
	return nil
}

func (p Place) schema() string { return Identifier(p.Database) + "." + Identifier(p.Schema) }

// asAdmin is the step before every script's SQL.
const asAdmin = "Run the SQL in a Snowsight worksheet as ACCOUNTADMIN."

// SetupSQL is what the customer runs to let a destination in: a role that
// may use the warehouse and the database and create tables in the schema,
// which it makes if there is none, and nothing else, as the temporary
// tables and stages the sink loads batches through need only the schema's
// usage; a network policy that lets only Changeport's addresses sign in;
// and a service user with the role, the policy and Changeport's public key,
// without a password. Running it again changes nothing but the key and the
// addresses.
func SetupSQL(names Names, place Place, key *rsa.PublicKey, addresses []netip.Prefix) (Script, error) {
	if err := place.Validate(); err != nil {
		return Script{}, err
	}
	public, err := PublicKey(key)
	if err != nil {
		return Script{}, err
	}
	allowed, err := ipList(addresses)
	if err != nil {
		return Script{}, err
	}
	role, user, policy := Identifier(names.Role), Identifier(names.User), Identifier(names.NetworkPolicy)
	var sql strings.Builder
	fmt.Fprintf(&sql, "CREATE ROLE IF NOT EXISTS %s;\n", role)
	// The account's administrators see the tables the role creates.
	fmt.Fprintf(&sql, "GRANT ROLE %s TO ROLE SYSADMIN;\n", role)
	fmt.Fprintf(&sql, "GRANT USAGE ON WAREHOUSE %s TO ROLE %s;\n", Identifier(place.Warehouse), role)
	fmt.Fprintf(&sql, "GRANT USAGE ON DATABASE %s TO ROLE %s;\n", Identifier(place.Database), role)
	fmt.Fprintf(&sql, "CREATE SCHEMA IF NOT EXISTS %s;\n", place.schema())
	fmt.Fprintf(&sql, "GRANT USAGE, CREATE TABLE ON SCHEMA %s TO ROLE %s;\n", place.schema(), role)
	fmt.Fprintf(&sql, "CREATE NETWORK POLICY IF NOT EXISTS %s ALLOWED_IP_LIST = (%s);\n", policy, allowed)
	fmt.Fprintf(&sql, "ALTER NETWORK POLICY %s SET ALLOWED_IP_LIST = (%s);\n", policy, allowed)
	fmt.Fprintf(&sql, "CREATE USER IF NOT EXISTS %s TYPE = SERVICE;\n", user)
	fmt.Fprintf(&sql, "ALTER USER %s SET\n  RSA_PUBLIC_KEY = %s\n  DEFAULT_ROLE = %s\n  DEFAULT_WAREHOUSE = %s\n  NETWORK_POLICY = %s;\n",
		user, literal(public), role, Identifier(place.Warehouse), policy)
	fmt.Fprintf(&sql, "GRANT ROLE %s TO USER %s;\n", role, user)
	return Script{Steps: []string{asAdmin}, SQL: sql.String()}, nil
}

// KeySlot is one of the two public keys a Snowflake user may have. A new key
// goes in the slot the current key is not in, so that the sink signs in with
// the old key until it moves to the new one.
type KeySlot int

// The slots.
const (
	FirstKey  KeySlot = 1
	SecondKey KeySlot = 2
)

func (s KeySlot) parameter() (string, error) {
	switch s {
	case FirstKey:
		return "RSA_PUBLIC_KEY", nil
	case SecondKey:
		return "RSA_PUBLIC_KEY_2", nil
	}
	return "", fmt.Errorf("no key slot %d", s)
}

// NewKeySQL puts a new public key in the user's slot.
func NewKeySQL(names Names, slot KeySlot, key *rsa.PublicKey) (Script, error) {
	parameter, err := slot.parameter()
	if err != nil {
		return Script{}, err
	}
	public, err := PublicKey(key)
	if err != nil {
		return Script{}, err
	}
	return Script{
		Steps: []string{asAdmin},
		SQL:   fmt.Sprintf("ALTER USER %s SET %s = %s;\n", Identifier(names.User), parameter, literal(public)),
	}, nil
}

// OldKeySQL removes the key in the user's slot, once the sink signs in with
// the other one.
func OldKeySQL(names Names, slot KeySlot) (Script, error) {
	parameter, err := slot.parameter()
	if err != nil {
		return Script{}, err
	}
	return Script{Steps: []string{asAdmin}, SQL: fmt.Sprintf("ALTER USER %s UNSET %s;\n", Identifier(names.User), parameter)}, nil
}

// AddressesSQL lets Changeport's new addresses sign in as the user, and no
// others.
func AddressesSQL(names Names, addresses []netip.Prefix) (Script, error) {
	allowed, err := ipList(addresses)
	if err != nil {
		return Script{}, err
	}
	return Script{
		Steps: []string{asAdmin},
		SQL:   fmt.Sprintf("ALTER NETWORK POLICY %s SET ALLOWED_IP_LIST = (%s);\n", Identifier(names.NetworkPolicy), allowed),
	}, nil
}

// CleanupSQL removes what a deleted destination left in the customer's
// account: its user, network policy and role, and the offsets tables and the
// saved copies of its warehouse tables, by name. The warehouse tables stay, with their data:
// Snowflake gives a dropped role's objects to the role that drops it. Each
// statement is a plain one, which needs no warehouse: a block that finds the
// tables itself would, and one a resource monitor suspended runs none.
func CleanupSQL(names Names, place Place, tables []string) (Script, error) {
	if err := place.Validate(); err != nil {
		return Script{}, err
	}
	var sql strings.Builder
	// The policy goes after the user, as a policy in use cannot be dropped,
	// and the tables last, which fail if the schema is gone.
	fmt.Fprintf(&sql, "DROP USER IF EXISTS %s;\n", Identifier(names.User))
	fmt.Fprintf(&sql, "DROP NETWORK POLICY IF EXISTS %s;\n", Identifier(names.NetworkPolicy))
	fmt.Fprintf(&sql, "DROP ROLE IF EXISTS %s;\n", Identifier(names.Role))
	for _, table := range tables {
		fmt.Fprintf(&sql, "DROP TABLE IF EXISTS %s.%s;\n", place.schema(), Identifier(names.OffsetsTable(table)))
		fmt.Fprintf(&sql, "DROP TABLE IF EXISTS %s.%s;\n", place.schema(), Identifier(CountedTable(table)))
	}
	return Script{
		Steps: []string{
			asAdmin,
			fmt.Sprintf("The warehouse tables stay in %s.%s, owned by the role that runs the SQL.", place.Database, place.Schema),
			fmt.Sprintf("Tables you removed from the destination earlier may have left small ones there whose names start with %s: drop those too.", names.OffsetsPrefix),
		},
		SQL: sql.String(),
	}, nil
}

// ipList is a network policy's ALLOWED_IP_LIST: each address, or each range
// in CIDR notation.
func ipList(addresses []netip.Prefix) (string, error) {
	if len(addresses) == 0 {
		return "", errors.New("no addresses to allow")
	}
	quoted := make([]string, len(addresses))
	for i, prefix := range addresses {
		switch {
		case !prefix.IsValid():
			return "", fmt.Errorf("address %d is not valid", i+1)
		case !prefix.Addr().Is4():
			// Snowflake's network policies allow IPv4 addresses only.
			return "", fmt.Errorf("%s is not an IPv4 address", prefix)
		case prefix.IsSingleIP():
			quoted[i] = literal(prefix.Addr().String())
		default:
			quoted[i] = literal(prefix.Masked().String())
		}
	}
	return strings.Join(quoted, ", "), nil
}
