// Package snowflake connects to the Snowflake accounts of customers'
// destinations, into which Changeport merges their sources' tables
// (docs/snowflake.md).
package snowflake

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"time"

	sf "github.com/snowflakedb/gosnowflake"
)

// Account is how Changeport signs in to a Snowflake account: as a service
// user with a key pair, never a password.
type Account struct {
	// Identifier is the account's identifier, <organization>-<account>.
	Identifier string
	User       string
	Key        *rsa.PrivateKey
	// Role, Warehouse, Database and Schema are every session's, where set;
	// otherwise the user's defaults. Set here rather than with USE, they hold
	// for every connection of the pool.
	Role, Warehouse, Database, Schema string
}

// Open returns a pool of connections to the account. Each connection signs
// in as the user with a token the key signs, and nothing is sent until the
// first query.
//
// A statement waits at most five minutes for a lock, not Snowflake's 12
// hours, so that a lock left behind, such as by a killed sink's open
// transaction, fails the statement rather than stalling it for half a day.
func Open(account Account) *sql.DB {
	lockTimeout := "300"
	db := sql.OpenDB(sf.NewConnector(sf.SnowflakeDriver{}, sf.Config{
		Account:       account.Identifier,
		User:          account.User,
		Authenticator: sf.AuthTypeJwt,
		PrivateKey:    account.Key,
		Role:          account.Role,
		Warehouse:     account.Warehouse,
		Database:      account.Database,
		Schema:        account.Schema,
		Params:        map[string]*string{"LOCK_TIMEOUT": &lockTimeout},
	}))
	// Snowflake ends a session idle for four hours, or as little as five
	// minutes under a customer's session policy, and gosnowflake does not
	// tell database/sql that such a connection is dead: a sink that catches
	// up hourly or daily would reuse it, and fail, forever.
	db.SetConnMaxIdleTime(4 * time.Minute)
	return db
}

// keyBits is the size of the keys Changeport generates, as Snowflake asks.
const keyBits = 2048

// GenerateKey returns a new key pair for a destination's user, and its
// private half in PKCS#8 PEM, for the destination's Secret.
func GenerateKey() (*rsa.PrivateKey, []byte, error) {
	key, err := rsa.GenerateKey(rand.Reader, keyBits)
	if err != nil {
		return nil, nil, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// PublicKey is a public key as a Snowflake user's RSA_PUBLIC_KEY takes it:
// the base64 of its DER, a PEM file without its BEGIN and END lines.
func PublicKey(key *rsa.PublicKey) (string, error) {
	if key == nil {
		return "", errors.New("no public key")
	}
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(der), nil
}

// ParsePublicKey reads a public key as PublicKey writes it, such as from a
// destination's status.
func ParsePublicKey(value string) (*rsa.PublicKey, error) {
	der, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Errorf("the public key is not base64: %w", err)
	}
	key, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, fmt.Errorf("parse the public key: %w", err)
	}
	rsaKey, ok := key.(*rsa.PublicKey)
	if !ok {
		return nil, fmt.Errorf("the public key is a %T, not an RSA key", key)
	}
	return rsaKey, nil
}

// ParsePrivateKey reads an unencrypted RSA key in PKCS#8 PEM, as
// `openssl pkcs8 -topk8 -nocrypt` writes it.
func ParsePrivateKey(data []byte) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "PRIVATE KEY" {
		return nil, errors.New("not an unencrypted PKCS#8 private key in PEM")
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse the private key: %w", err)
	}
	rsaKey, ok := key.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("a %T, not an RSA key", key)
	}
	return rsaKey, nil
}
