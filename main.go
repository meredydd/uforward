package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

type config struct {
	listenAddr      string
	target          string
	metricsAddr     string
	summaryInterval time.Duration
	dialTimeout     time.Duration
}

const usage = `uforward forwards TCP connections from a local port to a destination.

Usage:
  uforward [flags] <listen-port> <destination host:port>

Example:
  uforward 8080 db.internal:5432

The destination host is resolved afresh for every connection (never cached).
Counters are exposed in Prometheus format at the metrics address (/metrics)
and a summary line is printed to standard output periodically.

Flags:
`

// parseArgs parses command-line arguments into a config. It is separate from
// main so it can be unit tested. flags is the program arguments excluding the
// program name.
func parseArgs(name string, args []string, out io.Writer) (config, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(out)

	metricsAddr := fs.String("metrics-addr", ":9090", "address for the Prometheus metrics HTTP endpoint")
	summaryInterval := fs.Duration("summary-interval", 5*time.Minute, "how often to print a stats summary to stdout")
	dialTimeout := fs.Duration("dial-timeout", 10*time.Second, "timeout for dialing the destination")

	fs.Usage = func() {
		fmt.Fprint(out, usage)
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return config{}, err
	}

	rest := fs.Args()
	if len(rest) != 2 {
		fs.Usage()
		return config{}, fmt.Errorf("expected exactly 2 positional arguments (listen-port and destination), got %d", len(rest))
	}

	port := rest[0]
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return config{}, fmt.Errorf("invalid listen port %q: must be an integer in 1-65535", port)
	}

	target := rest[1]
	if _, _, err := net.SplitHostPort(target); err != nil {
		return config{}, fmt.Errorf("invalid destination %q: must be host:port: %v", target, err)
	}

	return config{
		listenAddr:      ":" + port,
		target:          target,
		metricsAddr:     *metricsAddr,
		summaryInterval: *summaryInterval,
		dialTimeout:     *dialTimeout,
	}, nil
}

// metricsHandler serves the Prometheus exposition of stats at /metrics and a
// minimal index at /.
func metricsHandler(stats *Stats) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", metricsContentType)
		_ = stats.WritePrometheus(w)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprintln(w, "uforward. Metrics at /metrics")
	})
	return mux
}

// runSummaryLoop prints a stats summary to out every interval until ctx ends.
func runSummaryLoop(ctx context.Context, interval time.Duration, stats *Stats, out io.Writer) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fmt.Fprintf(out, "%s uforward stats: %s\n",
				time.Now().Format(time.RFC3339), stats.Summary())
		}
	}
}

func main() {
	cfg, err := parseArgs(os.Args[0], os.Args[1:], os.Stderr)
	if err != nil {
		if err == flag.ErrHelp {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stats := &Stats{}
	fwd := &Forwarder{
		Target:      cfg.target,
		DialTimeout: cfg.dialTimeout,
		Stats:       stats,
		Logger:      log.New(os.Stderr, "", log.LstdFlags),
	}

	if err := fwd.Listen(cfg.listenAddr); err != nil {
		fmt.Fprintln(os.Stderr, "error: listen:", err)
		os.Exit(1)
	}

	// Metrics HTTP server.
	metricsSrv := &http.Server{Addr: cfg.metricsAddr, Handler: metricsHandler(stats)}
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server: %v", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = metricsSrv.Shutdown(shutCtx)
	}()

	go runSummaryLoop(ctx, cfg.summaryInterval, stats, os.Stdout)

	log.Printf("forwarding %s -> %s (metrics on %s)", fwd.Addr(), cfg.target, cfg.metricsAddr)
	if err := fwd.Serve(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "error: serve:", err)
		os.Exit(1)
	}
	log.Printf("shut down; final stats: %s", stats.Summary())
}
