package snowflake

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/ReneP92/changeport/internal/cdc"
)

// Limits on destinations.
const (
	// MaxDestinationNameLength matches a source's, which keeps the names
	// derived from it short.
	MaxDestinationNameLength = 40
	// IDLength is the length of a destination's ID.
	IDLength = 6
	// maxIdentifierLength is Snowflake's limit on an identifier, in
	// characters.
	maxIdentifierLength = 255
)

// destinationName is a Kubernetes name (a DNS label) that starts with a
// letter.
var destinationName = regexp.MustCompile(`^[a-z]([a-z0-9-]*[a-z0-9])?$`)

// ValidateName checks a destination's name, which is its resource's name.
func ValidateName(name string) error {
	switch {
	case name == "":
		return errors.New("name the destination")
	case len(name) > MaxDestinationNameLength:
		return fmt.Errorf("use at most %d characters", MaxDestinationNameLength)
	case !destinationName.MatchString(name):
		return errors.New("use lowercase letters, digits and dashes, starting with a letter and ending with a letter or digit")
	}
	return nil
}

// idCharacters are the characters of a destination's ID.
const idCharacters = "abcdefghijklmnopqrstuvwxyz0123456789"

// NewID returns a random ID for a new destination. It makes the names a
// destination leaves in the customer's account unique to it, so that a new
// destination of an old one's name never signs in as the old one's user or
// resumes from its offsets.
func NewID() string {
	random := make([]byte, IDLength)
	_, _ = rand.Read(random) // never returns an error
	id := make([]byte, IDLength)
	for i, b := range random {
		// 256 is not a multiple of 36, which skews the first 4 characters a
		// little; an ID needs to be unique, not uniform.
		id[i] = idCharacters[int(b)%len(idCharacters)]
	}
	return string(id)
}

// ValidateID checks a destination's ID.
func ValidateID(id string) error {
	if len(id) != IDLength || strings.Trim(id, idCharacters) != "" {
		return fmt.Errorf("a destination's ID is %d lowercase letters and digits, not %q", IDLength, id)
	}
	return nil
}

// Names are the names a destination uses in the customer's account.
type Names struct {
	// Destination is the destination's name.
	Destination string
	// User is the service user Changeport signs in as, Role its role and
	// NetworkPolicy the policy that lets only Changeport's addresses sign
	// in as it. The three share one name.
	User, Role, NetworkPolicy string
	// OffsetsPrefix starts the names of the tables, in the destination's
	// schema, of the offsets its tables have merged up to: each warehouse
	// table has one of its own, OffsetsTable.
	OffsetsPrefix string
}

// NamesFor returns the names of the destination with the given name and ID:
// CHANGEPORT_<NAME>_<ID> for the user, the role and the network policy, and
// _CHANGEPORT_OFFSETS_<NAME>_<ID>_ before its offsets tables' keys, with the name's
// dashes as underscores, in upper case as Snowflake keeps unquoted names.
func NamesFor(name, id string) (Names, error) {
	if err := ValidateName(name); err != nil {
		return Names{}, fmt.Errorf("destination name %q: %w", name, err)
	}
	if err := ValidateID(id); err != nil {
		return Names{}, err
	}
	suffix := strings.ToUpper(strings.ReplaceAll(name, "-", "_") + "_" + id)
	return Names{
		Destination:   name,
		User:          "CHANGEPORT_" + suffix,
		Role:          "CHANGEPORT_" + suffix,
		NetworkPolicy: "CHANGEPORT_" + suffix,
		OffsetsPrefix: metadataPrefix + "OFFSETS_" + suffix + "_",
	}, nil
}

// OffsetsTable is the name of a warehouse table's offsets table. Tables of
// their own let the merges of a destination's tables run side by side, as
// each locks its own.
func (n Names) OffsetsTable(warehouseTable string) string {
	return n.OffsetsPrefix + TableKey(warehouseTable)
}

// TableKey stands for a warehouse table in the names of the tables
// Changeport keeps for it, which its own name may be too long for: the first
// 12 hex digits of its SHA-256.
func TableKey(warehouseTable string) string {
	sum := sha256.Sum256([]byte(warehouseTable))
	return strings.ToUpper(hex.EncodeToString(sum[:6]))
}

// CountedPrefix starts the names of the saved copies of warehouse tables
// whose row counts differed from Postgres's, before their TableKey.
const CountedPrefix = metadataPrefix + "COUNTED_"

// CountedTable is the name of a warehouse table's saved copy.
func CountedTable(warehouseTable string) string { return CountedPrefix + TableKey(warehouseTable) }

// metadataPrefix starts the names of the columns Changeport adds to every
// warehouse table and of its own tables, which no source column or table
// may take.
const metadataPrefix = "_CHANGEPORT_"

// accountIdentifier is an account identifier in its preferred form,
// <organization>-<account>: an organization's name has letters and digits,
// an account's also underscores.
var accountIdentifier = regexp.MustCompile(`^[A-Z0-9]+-[A-Z0-9_]+$`)

// NormalizeAccount returns the account identifier the customer entered in
// the form Changeport signs in with, ORGANIZATION-ACCOUNT. It also takes the
// forms Snowflake shows elsewhere: ORGANIZATION.ACCOUNT, as in SQL, and the
// account's URL.
func NormalizeAccount(input string) (string, error) {
	account := strings.TrimSpace(input)
	account = strings.TrimPrefix(strings.TrimPrefix(account, "https://"), "http://")
	account = strings.TrimSuffix(account, "/")
	account = strings.TrimSuffix(strings.ToLower(account), ".snowflakecomputing.com")
	account = strings.ToUpper(account)
	if organization, name, ok := strings.Cut(account, "."); ok && !strings.Contains(name, ".") {
		account = organization + "-" + name
	}
	switch {
	case account == "":
		return "", errors.New("enter the account identifier")
	case len(account) > maxIdentifierLength:
		return "", fmt.Errorf("use at most %d characters", maxIdentifierLength)
	case !accountIdentifier.MatchString(account):
		return "", errors.New("enter the account identifier as ORGANIZATION-ACCOUNT, as Snowsight shows it under your account's details; an account locator, such as XY12345.us-east-1, does not work")
	}
	return account, nil
}

// unquoted is an identifier Snowflake takes without quotes, as it keeps such
// identifiers: in upper case.
var unquoted = regexp.MustCompile(`^[A-Z_][A-Z0-9_$]*$`)

// ObjectName returns the name of a database, schema or warehouse the
// customer entered, in upper case as Snowflake keeps unquoted names: the
// customer enters it as they would in SQL, without quotes.
func ObjectName(input string) (string, error) {
	name := strings.ToUpper(strings.TrimSpace(input))
	switch {
	case name == "":
		return "", errors.New("enter a name")
	case len(name) > maxIdentifierLength:
		return "", fmt.Errorf("use at most %d characters", maxIdentifierLength)
	case !unquoted.MatchString(name):
		return "", errors.New("use letters, digits, underscores and dollar signs, starting with a letter or underscore")
	}
	return name, nil
}

// WarehouseName returns the Snowflake name of a source's table or column.
// A Postgres name that Snowflake would take without quotes, such as orders,
// lands in upper case, ORDERS, so that the customer's queries need no
// quotes either; any other name, such as order-items, lands exactly as it
// is, which queries quote: "order-items".
func WarehouseName(postgres string) string {
	if upper := strings.ToUpper(postgres); unquoted.MatchString(upper) {
		return upper
	}
	return postgres
}

// TableWarehouseName returns the name of a source's table's warehouse
// table: the Postgres table's name, without its schema, as all of a
// destination's tables land in its one schema; or a custom source's topic,
// its dots and dashes as underscores, so that orders.v1 lands in ORDERS_V1.
func TableWarehouseName(table cdc.Table) string {
	if table.Schema == "" {
		return WarehouseName(strings.NewReplacer(".", "_", "-", "_").Replace(table.Name))
	}
	return WarehouseName(table.Name)
}

// Noun names a source's table in a sentence: table public.orders, or topic
// orders.v1.
func Noun(table cdc.Table) string {
	if table.Schema == "" {
		return "topic " + table.Name
	}
	return "table " + table.String()
}

// TableName is the warehouse table of one of a destination's tables, and
// the problem that stops the table from having it, if any.
type TableName struct {
	Table   cdc.Table
	Name    string
	Problem string
}

// TableNames returns the warehouse tables of a destination's tables, in the
// order of the tables, each with the problem that stops it, if any, as
// TableWarehouseName names them; two tables of the same name in different
// Postgres schemas, or topics orders.v1 and orders-v1, therefore need two
// destinations.
func TableNames(tables []cdc.Table) []TableName {
	result := make([]TableName, len(tables))
	for i, table := range tables {
		result[i] = TableName{Table: table, Name: TableWarehouseName(table)}
		result[i].Problem = nameProblem(result[i].Name)
	}
	for i := range result {
		if result[i].Problem != "" {
			continue
		}
		j := slices.IndexFunc(result, func(other TableName) bool { return other.Name == result[i].Name })
		if j != i {
			result[i].Problem = fmt.Sprintf("its warehouse table %s would be %s's too; deliver one of them in another destination, to another schema", result[i].Name, Noun(result[j].Table))
		}
	}
	return result
}

// nameProblem says what stops a name from being a warehouse table's or
// column's, if anything.
func nameProblem(name string) string {
	switch {
	case len([]rune(name)) > maxIdentifierLength:
		return fmt.Sprintf("its name is longer than Snowflake's %d characters", maxIdentifierLength)
	case strings.HasPrefix(strings.ToUpper(name), metadataPrefix):
		return fmt.Sprintf("names starting with %s are Changeport's own", metadataPrefix)
	}
	return ""
}

// Columns returns the warehouse names of a table's columns, in their order,
// or the first problem that stops one of them: a name Changeport's own
// columns take, or two columns that would share a name in Snowflake.
func Columns(postgres []string) ([]string, error) {
	names := make([]string, len(postgres))
	for i, column := range postgres {
		names[i] = WarehouseName(column)
		if problem := nameProblem(names[i]); problem != "" {
			return nil, fmt.Errorf("column %s: %s", column, problem)
		}
		if j := slices.Index(names[:i], names[i]); j >= 0 {
			return nil, fmt.Errorf("columns %s and %s would both be %s in Snowflake", postgres[j], column, names[i])
		}
	}
	return names, nil
}

// Identifier quotes a Snowflake identifier. It always quotes, which keeps
// names exactly and works for names that are keywords, such as ORDER: an
// upper-case quoted name is the same as the name unquoted.
func Identifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// literal quotes a Snowflake string literal, in which a backslash starts an
// escape sequence.
func literal(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(value) + "'"
}
