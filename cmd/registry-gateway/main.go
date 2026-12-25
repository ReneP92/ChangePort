// Command registry-gateway serves a customer's schema registry to the
// customer's clients on the internet, over TLS on the cluster's certificate,
// for the customer's Kafka credentials and its custom sources'
// (internal/registrygateway).
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ReneP92/changeport/internal/registrygateway"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], logger)
	stop()
	if err != nil {
		logger.Error("registry gateway failed", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("registry-gateway", flag.ContinueOnError)
	listen := fs.String("listen", ":8443", "address of the TLS listener customers reach")
	healthListen := fs.String("health-listen", ":8080", "address of /healthz and /readyz, for the kubelet, and /custom-sources, for the custom source controller")
	upstream := fs.String("upstream", "", "the registry's Confluent-compatible API, such as http://changeport-registry:8080/apis/ccompat/v7 (required)")
	username := fs.String("username", "admin", "the customer's Kafka user")
	passwordFile := fs.String("password-file", "/etc/changeport/kafka-user/password", "the file holding the Kafka user's password")
	certFile := fs.String("cert-file", "/etc/changeport/tls/tls.crt", "the TLS certificate")
	keyFile := fs.String("key-file", "/etc/changeport/tls/tls.key", "the TLS certificate's key")
	sources := fs.String("sources", "", "comma-separated names of the customer's Postgres sources, whose schemas customers may not change")
	shutdownDelay := fs.Duration("shutdown-delay", 10*time.Second, "how long to keep serving once asked to stop: first ready, while the load balancer leaves the node, then as long again not ready, while the node leaves the gateway")
	var customSources []registrygateway.CustomSource
	fs.Func("custom-source", "a custom source, as name:user:password-file:topic,topic (repeated)", func(value string) error {
		source, err := parseCustomSource(value)
		customSources = append(customSources, source)
		return err
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	upstreamURL, err := url.Parse(*upstream)
	if err != nil || upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		return fmt.Errorf("-upstream %q is not a URL", *upstream)
	}
	var sourceNames []string
	for name := range strings.SplitSeq(*sources, ",") {
		if name != "" {
			sourceNames = append(sourceNames, name)
		}
	}
	gateway := registrygateway.New(registrygateway.Config{
		Upstream: upstreamURL, Username: *username, PasswordFile: *passwordFile, Sources: sourceNames, CustomSources: customSources, Logger: logger,
	})
	certificate := &registrygateway.Certificate{CertFile: *certFile, KeyFile: *keyFile}
	if _, err := certificate.Get(nil); err != nil {
		return err
	}
	server := &http.Server{
		Addr:              *listen,
		Handler:           closingOnceDone(ctx, gateway),
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: certificate.Get},
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
	unready := make(chan struct{})
	health := &http.Server{
		Addr:              *healthListen,
		Handler:           healthHandler(unready, gateway),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errs := make(chan error, 2)
	go func() { errs <- server.ListenAndServeTLS("", "") }()
	go func() { errs <- health.ListenAndServe() }()
	names := make([]string, len(customSources))
	for i, source := range customSources {
		names[i] = source.Name
	}
	logger.Info("registry gateway listening", "address", *listen, "upstream", upstreamURL.String(), "sources", sourceNames, "customSources", names)
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
	}
	// A roll, as a new custom source's user brings, stops each pod while the
	// load balancer may still send it connections: it keeps serving them for
	// a while before it stops, closing each after its answer, so that clients
	// open their next one where the load balancer sends it.
	//
	// Kubernetes sends a stopping pod connections only while its node has no
	// other, and only while it is ready. So it stays ready until the load
	// balancer has left the node, whose connections would be dropped
	// otherwise, and is not ready well before it stops, or it would be sent
	// those of the next pod to stop there.
	logger.Info("stopping", "unready after", shutdownDelay.String(), "after", (2 * *shutdownDelay).String())
	time.AfterFunc(*shutdownDelay, func() { close(unready) })
	select {
	case err := <-errs:
		return err
	case <-time.After(2 * *shutdownDelay):
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	err = errors.Join(server.Shutdown(shutdown), health.Shutdown(shutdown))
	return err
}

// closingOnceDone has next's answers close their connections once ctx is done.
// The server's SetKeepAlivesEnabled would also close idle connections at
// once, along with any request a client is sending on one.
func closingOnceDone(ctx context.Context, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.Header().Set("Connection", "close")
		}
		next.ServeHTTP(w, r)
	})
}

// healthHandler serves /healthz, the gateway's liveness, /readyz, which
// fails once unready is closed, and /custom-sources, what the gateway knows of
// them.
func healthHandler(unready <-chan struct{}, gateway *registrygateway.Gateway) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+registrygateway.KnownSourcesPath, gateway.ServeKnownSources)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-unready:
			http.Error(w, "stopping", http.StatusServiceUnavailable)
		default:
			_, _ = w.Write([]byte("ok\n"))
		}
	})
	return mux
}

// parseCustomSource parses a custom source from name:user:password-file:topics,
// its topics comma-separated; names, users, paths and topics hold no colon.
func parseCustomSource(value string) (registrygateway.CustomSource, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return registrygateway.CustomSource{}, fmt.Errorf("custom source %q is not name:user:password-file:topic,topic", value)
	}
	source := registrygateway.CustomSource{Name: parts[0], User: parts[1], PasswordFile: parts[2]}
	if parts[3] == "" {
		return source, nil
	}
	for topic := range strings.SplitSeq(parts[3], ",") {
		if topic == "" {
			return registrygateway.CustomSource{}, fmt.Errorf("custom source %q has an empty topic", value)
		}
		source.Topics = append(source.Topics, topic)
	}
	return source, nil
}
