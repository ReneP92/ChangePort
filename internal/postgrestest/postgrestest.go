// Package postgrestest runs Postgres servers in Docker for tests against
// real ones: of the oldest version Changeport supports, the newest, and one
// too old.
package postgrestest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// The servers' images.
const (
	TooOld          = "postgres:13.23"
	OldestSupported = "postgres:14.24"
	Newest          = "postgres:18.6"
)

// The servers' superuser and its password, and their database.
const (
	User     = "postgres"
	Password = "admin"
	Database = "app"
)

// Require skips the test unless CHANGEPORT_POSTGRES_TESTS is 1, as
// hack/go-test.sh sets it.
func Require(t *testing.T) {
	t.Helper()
	if os.Getenv("CHANGEPORT_POSTGRES_TESTS") != "1" {
		t.Skip("set CHANGEPORT_POSTGRES_TESTS=1 to run the tests against Postgres in Docker, as hack/go-test.sh does")
	}
}

// PKI is a CA and a server certificate it signed for localhost, as PEM.
type PKI struct {
	CA, Cert, Key string
}

// NewPKI makes a CA and a server certificate.
func NewPKI(t *testing.T) PKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, server, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	encode := func(kind string, der []byte) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}))
	}
	return PKI{CA: encode("CERTIFICATE", caDER), Cert: encode("CERTIFICATE", certDER), Key: encode("PRIVATE KEY", keyDER)}
}

// Start runs a Postgres server in Docker with TLS and the given
// settings, with the database app, and returns its port on localhost once
// it takes connections. The key is written inside the container, as Postgres
// insists that its user owns it.
func Start(t *testing.T, image string, certs PKI, settings ...string) int {
	t.Helper()
	args := []string{"-c", "ssl=on", "-c", "ssl_cert_file=/tls/server.crt", "-c", "ssl_key_file=/tls/server.key"}
	for _, setting := range settings {
		args = append(args, "-c", setting)
	}
	script := `mkdir -p /tls && printf '%s' "$TLS_CERT" >/tls/server.crt && printf '%s' "$TLS_KEY" >/tls/server.key &&
chown -R postgres /tls && chmod 600 /tls/server.key && exec docker-entrypoint.sh postgres "$@"`
	run := append([]string{
		"run", "-d", "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=" + Password, "-e", "POSTGRES_DB=" + Database,
		"-e", "TLS_CERT=" + certs.Cert, "-e", "TLS_KEY=" + certs.Key, "--entrypoint", "sh", image, "-c", script, "postgres",
	}, args...)
	// Only the container's ID goes to standard output; pulling the image
	// reports to standard error.
	var stderr strings.Builder
	start := exec.CommandContext(t.Context(), "docker", run...) //nolint:gosec // G204: an image and a container of this package's
	start.Stderr = &stderr
	out, err := start.Output()
	if err != nil {
		t.Fatalf("starting %s: %v\n%s", image, err, stderr.String())
	}
	container := strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", "-v", container).Run() }) //nolint:gosec // G204: an image and a container of this package's
	// Docker publishes the port a moment after the container starts.
	deadline := time.Now().Add(90 * time.Second)
	var portText string
	for {
		out, _ := exec.CommandContext(t.Context(), "docker", "port", container, "5432/tcp").Output() //nolint:gosec // G204: an image and a container of this package's
		if _, portText, err = net.SplitHostPort(strings.TrimSpace(strings.Split(string(out), "\n")[0])); err == nil {
			break
		}
		if time.Now().After(deadline) {
			logs, _ := exec.Command("docker", "logs", container).CombinedOutput() //nolint:gosec // G204: a container of this package
			t.Fatalf("%s published no port: %v\n%s", image, err, logs)
		}
		time.Sleep(200 * time.Millisecond)
	}
	port, _ := strconv.Atoi(portText)

	// The image's entrypoint runs a server for its setup first, on its
	// socket only, then the server for good.
	for {
		conn, err := Connect(t.Context(), port, certs)
		if err == nil {
			_ = conn.Close(t.Context())
			return port
		}
		if time.Now().After(deadline) {
			logs, _ := exec.Command("docker", "logs", container).CombinedOutput() //nolint:gosec // G204: a container of this package
			t.Fatalf("%s did not take connections: %v\n%s", image, err, logs)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Connect logs in to a server as its superuser.
func Connect(ctx context.Context, port int, certs PKI) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig(fmt.Sprintf("host=localhost port=%d user=%s password=%s dbname=%s sslmode=disable", port, User, Password, Database))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(certs.CA)) {
		return nil, errors.New("the CA is not a PEM certificate")
	}
	config.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: "localhost"}
	return pgx.ConnectConfig(ctx, config)
}

// Run runs SQL on a server as its superuser, several statements at once, as
// psql does.
func Run(t *testing.T, port int, certs PKI, sql string) {
	t.Helper()
	conn, err := Connect(t.Context(), port, certs)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	if _, err := conn.PgConn().Exec(t.Context(), sql).ReadAll(); err != nil {
		t.Fatalf("running\n%s\nfailed: %v", sql, err)
	}
}
