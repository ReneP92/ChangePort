package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/ReneP92/changeport/internal/registrygateway"
)

func TestParseCustomSource(t *testing.T) {
	got, err := parseCustomSource("shop-app:source-shop-app:/etc/changeport/custom-sources/shop-app/password:orders,payments")
	want := registrygateway.CustomSource{
		Name: "shop-app", User: "source-shop-app", PasswordFile: "/etc/changeport/custom-sources/shop-app/password", Topics: []string{"orders", "payments"},
	}
	if err != nil || got.Name != want.Name || got.User != want.User || got.PasswordFile != want.PasswordFile || !slices.Equal(got.Topics, want.Topics) {
		t.Errorf("parseCustomSource() = %+v, %v; want %+v", got, err, want)
	}
	// A source whose topics all fall under a Postgres source's prefix
	// writes none, but its user still reads.
	if got, err := parseCustomSource("shop-app:source-shop-app:/p:"); err != nil || len(got.Topics) != 0 {
		t.Errorf("parseCustomSource() without topics = %+v, %v", got, err)
	}
	for _, bad := range []string{"", "shop-app", "shop-app:source-shop-app:/p", ":source-shop-app:/p:orders", "shop-app::/p:orders", "shop-app:source-shop-app::orders", "shop-app:u:/p:orders,,payments"} {
		if _, err := parseCustomSource(bad); err == nil {
			t.Errorf("parseCustomSource(%q) succeeded", bad)
		}
	}
}

// Once asked to stop, the gateway serves for a while, as the load balancer
// still sends it connections, and closes each after its answer, so that
// clients open their next one where the load balancer sends it. It stays
// ready at first, without which Kubernetes would drop them, and serves on
// once it is not, until Kubernetes sends it none.
func TestServesWhileStopping(t *testing.T) {
	upstream := httptest.NewServer(http.NotFoundHandler())
	defer upstream.Close()
	dir := t.TempDir()
	certFile, keyFile := writeCertificate(t, dir)
	listen, health := freeAddress(t), freeAddress(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	stopped := make(chan error, 1)
	go func() {
		stopped <- run(ctx, []string{
			"-listen=" + listen, "-health-listen=" + health, "-upstream=" + upstream.URL, "-shutdown-delay=5s",
			"-cert-file=" + certFile, "-key-file=" + keyFile, "-password-file=" + filepath.Join(dir, "password"),
		}, slog.New(slog.DiscardHandler))
	}()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	reused := false
	trace := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
		GotConn: func(connection httptrace.GotConnInfo) { reused = connection.Reused },
	})
	get := func(url string) (status int, closes bool, err error) {
		request, err := http.NewRequestWithContext(trace, http.MethodGet, url, http.NoBody)
		if err != nil {
			return 0, false, err
		}
		response, err := client.Do(request)
		if err != nil {
			return 0, false, err
		}
		_, err = io.Copy(io.Discard, response.Body)
		return response.StatusCode, response.Close, errors.Join(err, response.Body.Close())
	}
	for _, url := range []string{"https://" + listen, "http://" + health + "/readyz"} {
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			_, closes, err := get(url)
			if err == nil {
				if closes {
					t.Errorf("%s closes connections before the gateway stops", url)
				}
				break
			}
			select {
			case err := <-stopped:
				t.Fatalf("the gateway does not start: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s does not answer: %v", url, err)
			}
		}
	}

	if status, _, err := get("http://" + health + registrygateway.KnownSourcesPath); err != nil || status != http.StatusOK {
		t.Errorf("GET %s = %d, %v; want 200", registrygateway.KnownSourcesPath, status, err)
	}

	stop()
	for {
		_, closes, err := get("https://" + listen)
		if err != nil {
			t.Fatalf("a request while the gateway stops: %v", err)
		}
		if !reused {
			t.Fatal("the gateway closes an idle connection as it starts to stop, with any request on its way there")
		}
		if closes {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if status, _, err := get("http://" + health + "/readyz"); err != nil || status != http.StatusOK {
		t.Errorf("GET /readyz as the gateway starts to stop = %d, %v; want 200", status, err)
	}
	for status := http.StatusOK; status != http.StatusServiceUnavailable; time.Sleep(10 * time.Millisecond) {
		var err error
		if status, _, err = get("http://" + health + "/readyz"); err != nil {
			t.Fatalf("the gateway stops without failing its readiness first: %v", err)
		}
	}
	if _, _, err := get("https://" + listen); err != nil {
		t.Errorf("a request once the gateway is not ready: %v", err)
	}
	if status, _, err := get("http://" + health + "/healthz"); err != nil || status != http.StatusOK {
		t.Errorf("GET /healthz while the gateway stops = %d, %v; want 200", status, err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Errorf("run() = %v once stopped", err)
		}
	case <-time.After(20 * time.Second):
		t.Error("the gateway does not stop")
	}
}

// writeCertificate writes a self-signed certificate and its key into dir.
func writeCertificate(t *testing.T, dir string) (certFile, keyFile string) {
	t.Helper()
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	certificate := server.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	for file, block := range map[string]*pem.Block{
		certFile: {Type: "CERTIFICATE", Bytes: certificate.Certificate[0]},
		keyFile:  {Type: "PRIVATE KEY", Bytes: key},
	} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	return listener.Addr().String()
}
