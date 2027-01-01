package cdc

import (
	"cmp"
	"errors"

	"github.com/ReneP92/changeport/api/v1alpha1"
)

// SourceConnection is how Changeport signs in to a source's database: as
// the source's role, with its password from the Connect worker's Secret.
func SourceConnection(c v1alpha1.PostgresConnection, names Names, password []byte) (Connection, error) {
	if len(password) == 0 {
		return Connection{}, errors.New("the source has no password in the Connect worker's Secret")
	}
	return Connection{
		Host: c.Host, Port: int(c.Port), Database: c.Database, User: names.Role, Password: string(password),
		TLSMode: TLSMode(cmp.Or(c.TLS.Mode, v1alpha1.TLSVerifyFull)), CA: c.TLS.CA,
	}, nil
}
