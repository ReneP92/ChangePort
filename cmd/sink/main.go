// Command sink lands the changes of a customer's Postgres CDC sources in
// their Snowflake destinations (docs/snowflake.md). It runs in the
// customer's namespace, reads each source's topics on the internal mTLS
// listener as the changeport-sink KafkaUser, decodes them with the schemas
// of the customer's registry, and MERGEs each table's changes into its
// warehouse table, with the offsets they reach, exactly once. It serves
// its metrics and health on -listen.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	sf "github.com/snowflakedb/gosnowflake"
	"github.com/twmb/franz-go/pkg/kgo"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ReneP92/changeport/api/v1alpha1"
	"github.com/ReneP92/changeport/internal/cdc"
	"github.com/ReneP92/changeport/internal/kafkatls"
	"github.com/ReneP92/changeport/internal/sink"
	"github.com/ReneP92/changeport/internal/tail"
)

func main() {
	// hamba/avro decodes a local timestamp by subtracting the process's zone
	// offset, which in a zone with daylight saving reads two wall clocks an
	// hour apart as the same time.
	time.Local = time.UTC
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stderr)
	stop()
	if errors.Is(err, flag.ErrHelp) {
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

type options struct {
	namespace   string
	bootstrap   string
	cert, key   string
	ca          string
	registryURL string
	// allowPrivateDatabases lets the sink count rows in databases on
	// private addresses.
	allowPrivateDatabases bool
	resync                time.Duration
	listen                string
}

func run(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("sink", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o options
	fs.StringVar(&o.namespace, "namespace", "", "the customer's namespace, whose Snowflake destinations it lands (required)")
	fs.StringVar(&o.bootstrap, "bootstrap", "", "bootstrap address of the internal mTLS listener (required)")
	fs.StringVar(&o.cert, "cert", "/etc/changeport/sink-user/user.crt", "client certificate of the sink's KafkaUser")
	fs.StringVar(&o.key, "key", "/etc/changeport/sink-user/user.key", "private key of the sink's KafkaUser")
	fs.StringVar(&o.ca, "ca", "/etc/changeport/cluster-ca/ca.crt", "the Kafka cluster's CA certificate")
	fs.StringVar(&o.registryURL, "registry-url", "", "the customer's schema registry, such as http://changeport-registry.customer-acme.svc:8080 (required)")
	fs.BoolVar(&o.allowPrivateDatabases, "allow-private-databases", false,
		"count the rows of Postgres sources on private addresses too, as on kind, where a Postgres on the cluster stands in for customers' databases")
	fs.DurationVar(&o.resync, "resync", 15*time.Second, "how often to read the destinations again")
	fs.StringVar(&o.listen, "listen", ":8080", "address to serve /metrics, /healthz and /readyz on")
	if err := fs.Parse(args); err != nil {
		return err
	}
	for name, value := range map[string]string{"-namespace": o.namespace, "-bootstrap": o.bootstrap, "-registry-url": o.registryURL} {
		if value == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	_ = sf.GetLogger().SetLogLevel("error")

	tlsConfig, err := kafkatls.Config(o.cert, o.key, o.ca)
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	config, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	// No cache: the sink's Role lets it read only its destinations' key
	// Secrets, by name, which a cache could not list.
	kube, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return err
	}

	registry := prometheus.NewRegistry()
	// The process's start time tells the operators' alerts that the sink
	// restarted (docs/runbook.md, A Snowflake sink restarts).
	registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}), collectors.NewGoCollector())
	schemas := &tail.Registry{URL: o.registryURL}
	engine := &sink.Engine{
		Kafka:    []kgo.Opt{kgo.SeedBrokers(o.bootstrap), kgo.DialTLSConfig(tlsConfig)},
		Decoder:  &sink.Decoder{Schemas: schemas, Subjects: schemas},
		Reporter: &sink.StatusReporter{Client: kube, Namespace: o.namespace},
		Metrics:  sink.NewMetrics(registry),
		Logger:   logger,
		Checker:  &cdc.Checker{Guard: cdc.Guard{AllowPrivate: o.allowPrivateDatabases}},
	}
	health := &health{started: time.Now(), stale: 10 * o.resync}
	supervisor := &sink.Supervisor{
		Client: kube, Namespace: o.namespace, Run: engine.Run, Resync: o.resync, Logger: logger,
		Synced: health.succeeded,
	}
	server := &http.Server{Addr: o.listen, Handler: health.routes(registry), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("serving metrics and health failed", "error", err)
		}
	}()
	logger.Info("sink started", "namespace", o.namespace, "bootstrap", o.bootstrap)
	err = supervisor.Start(ctx)
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, server.Shutdown(shutdown))
}

// health reports the sink ready once it has read the destinations, and
// unhealthy when it has not for stale, so that Kubernetes restarts a sink
// that is stuck.
type health struct {
	started    time.Time
	stale      time.Duration
	lastSynced atomic.Int64
}

func (h *health) succeeded() { h.lastSynced.Store(time.Now().UnixNano()) }

func (h *health) routes(registry *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if h.lastSynced.Load() == 0 {
			http.Error(w, "the destinations have not been read yet", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		last := h.started
		if ns := h.lastSynced.Load(); ns != 0 {
			last = time.Unix(0, ns)
		}
		if time.Since(last) > h.stale {
			http.Error(w, "the destinations have not been read since "+last.UTC().Format(time.RFC3339), http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	return mux
}
