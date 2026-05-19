package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- test helpers ----------------------------------------------------------

// eventually polls cond until it is true or the timeout elapses.
func eventually(t *testing.T, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within timeout: %s", msg)
}

// echoServer starts a TCP server that echoes everything back, then closes the
// connection when the peer half-closes.
func echoServer(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				io.Copy(c, c)
				c.Close()
			}(c)
		}
	}()
	return ln
}

// greetServer starts a TCP server that writes msg to every connection and then
// closes it.
func greetServer(t *testing.T, msg string) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("greet listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				io.WriteString(c, msg)
				c.Close()
			}(c)
		}
	}()
	return ln
}

// refusedAddr returns an address that nothing is listening on, so dialing it
// is refused.
func refusedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// startForwarder starts a Forwarder on an ephemeral port and tears it down at
// the end of the test.
func startForwarder(t *testing.T, target string, dial DialFunc) *Forwarder {
	t.Helper()
	f := &Forwarder{
		Target:      target,
		DialTimeout: 2 * time.Second,
		Stats:       &Stats{},
		Dial:        dial,
		Logger:      log.New(io.Discard, "", 0),
	}
	if err := f.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("forwarder listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := f.Serve(ctx); err != nil {
			t.Errorf("Serve returned error: %v", err)
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return f
}

// ---- end-to-end tests ------------------------------------------------------

func TestForwardingBidirectional(t *testing.T) {
	backend := echoServer(t)
	f := startForwarder(t, backend.Addr().String(), nil)

	payload := []byte("hello, forwarder")

	client, err := net.Dial("tcp", f.Addr().String())
	if err != nil {
		t.Fatalf("dial forwarder: %v", err)
	}
	if _, err := client.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	// Signal EOF upstream so the echo server stops and closes.
	client.(*net.TCPConn).CloseWrite()

	got, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: got %q want %q", got, payload)
	}
	client.Close()

	eventually(t, "stats settle", func() bool {
		s := f.Stats.Snapshot()
		return s.Connections == 1 && s.Failures == 0 && s.Active == 0 &&
			s.BytesUp == int64(len(payload)) && s.BytesDown == int64(len(payload))
	})
}

func TestConnectionFailure(t *testing.T) {
	dead := refusedAddr(t)
	f := startForwarder(t, dead, nil)

	client, err := net.Dial("tcp", f.Addr().String())
	if err != nil {
		t.Fatalf("dial forwarder: %v", err)
	}
	// The forwarder accepts us but fails to reach the destination, so it
	// closes our connection without sending data.
	client.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 16)
	if n, err := client.Read(buf); err == nil {
		t.Fatalf("expected the connection to be closed, but read %d bytes", n)
	}
	client.Close()

	eventually(t, "failure recorded", func() bool {
		s := f.Stats.Snapshot()
		return s.Connections == 1 && s.Failures == 1 && s.Active == 0 &&
			s.BytesUp == 0 && s.BytesDown == 0
	})
}

func TestConcurrentConnections(t *testing.T) {
	backend := echoServer(t)
	f := startForwarder(t, backend.Addr().String(), nil)

	const n = 25
	var wg sync.WaitGroup
	var total int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload := []byte(strings.Repeat(fmt.Sprintf("c%d.", i), 64))
			atomic.AddInt64(&total, int64(len(payload)))

			c, err := net.Dial("tcp", f.Addr().String())
			if err != nil {
				t.Errorf("conn %d dial: %v", i, err)
				return
			}
			defer c.Close()
			if _, err := c.Write(payload); err != nil {
				t.Errorf("conn %d write: %v", i, err)
				return
			}
			c.(*net.TCPConn).CloseWrite()
			got, err := io.ReadAll(c)
			if err != nil {
				t.Errorf("conn %d read: %v", i, err)
				return
			}
			if !bytes.Equal(got, payload) {
				t.Errorf("conn %d echo mismatch", i)
			}
		}(i)
	}
	wg.Wait()

	eventually(t, "all connections accounted for", func() bool {
		s := f.Stats.Snapshot()
		return s.Connections == n && s.Failures == 0 && s.Active == 0 &&
			s.BytesUp == atomic.LoadInt64(&total) &&
			s.BytesDown == atomic.LoadInt64(&total)
	})
}

// TestReResolvesEachConnection verifies that the destination host string is
// passed to the dialer on every connection (so DNS is resolved afresh and a
// resolved address is never cached): when the dialer is pointed at a different
// backend between connections, the second connection reaches the new backend.
func TestReResolvesEachConnection(t *testing.T) {
	backendA := greetServer(t, "from-A")
	backendB := greetServer(t, "from-B")

	const targetName = "configured-destination.invalid:9999"

	var useB atomic.Bool
	var dialCalls atomic.Int32

	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		dialCalls.Add(1)
		// The forwarder must pass the configured host:port unchanged every
		// time; it must never substitute a previously resolved address.
		if address != targetName {
			t.Errorf("dialer called with %q, want %q (address must not be cached/pre-resolved)", address, targetName)
		}
		backend := backendA
		if useB.Load() {
			backend = backendB
		}
		return net.Dial(network, backend.Addr().String())
	}

	f := startForwarder(t, targetName, dial)

	read := func() string {
		c, err := net.Dial("tcp", f.Addr().String())
		if err != nil {
			t.Fatalf("dial forwarder: %v", err)
		}
		defer c.Close()
		b, err := io.ReadAll(c)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		return string(b)
	}

	if got := read(); got != "from-A" {
		t.Fatalf("first connection: got %q, want %q", got, "from-A")
	}

	// Change where the name resolves; a correct forwarder re-resolves and
	// reaches backend B on the next connection.
	useB.Store(true)

	if got := read(); got != "from-B" {
		t.Fatalf("second connection: got %q, want %q (destination was not re-resolved)", got, "from-B")
	}

	if c := dialCalls.Load(); c != 2 {
		t.Fatalf("dialer called %d times, want once per connection (2)", c)
	}
}

// ---- metrics / reporting tests --------------------------------------------

func TestMetricsEndpointScrapeable(t *testing.T) {
	stats := &Stats{}
	stats.Connections.Store(7)
	stats.Failures.Store(2)
	stats.Active.Store(1)
	stats.BytesUp.Store(1234)
	stats.BytesDown.Store(5678)

	srv := httptest.NewServer(metricsHandler(stats))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != metricsContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, metricsContentType)
	}
	body, _ := io.ReadAll(resp.Body)
	text := string(body)

	for _, want := range []string{
		"# TYPE uforward_connections_total counter",
		"uforward_connections_total 7",
		"# TYPE uforward_connection_failures_total counter",
		"uforward_connection_failures_total 2",
		"# TYPE uforward_active_connections gauge",
		"uforward_active_connections 1",
		"# TYPE uforward_bytes_total counter",
		`uforward_bytes_total{direction="upstream"} 1234`,
		`uforward_bytes_total{direction="downstream"} 5678`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics output missing %q\n---\n%s", want, text)
		}
	}

	// Index page and 404 behaviour.
	resp2, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Errorf("GET / status = %d, want 200", resp2.StatusCode)
	}
	resp3, err := http.Get(srv.URL + "/nope")
	if err != nil {
		t.Fatalf("GET /nope: %v", err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusNotFound {
		t.Errorf("GET /nope status = %d, want 404", resp3.StatusCode)
	}
}

// TestMetricsReflectForwarding is a full end-to-end check: traffic flows
// through the forwarder and is then observable on the metrics endpoint.
func TestMetricsReflectForwarding(t *testing.T) {
	backend := echoServer(t)
	f := startForwarder(t, backend.Addr().String(), nil)

	srv := httptest.NewServer(metricsHandler(f.Stats))
	t.Cleanup(srv.Close)

	payload := []byte("scrape-me")
	c, err := net.Dial("tcp", f.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c.Write(payload)
	c.(*net.TCPConn).CloseWrite()
	io.ReadAll(c)
	c.Close()

	want := fmt.Sprintf(`uforward_bytes_total{direction="upstream"} %d`, len(payload))
	eventually(t, "metrics reflect forwarded bytes", func() bool {
		resp, err := http.Get(srv.URL + "/metrics")
		if err != nil {
			return false
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return strings.Contains(string(body), want) &&
			strings.Contains(string(body), "uforward_connections_total 1")
	})
}

func TestWritePrometheusFormat(t *testing.T) {
	stats := &Stats{}
	stats.Connections.Store(3)
	var buf bytes.Buffer
	if err := stats.WritePrometheus(&buf); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	// Every metric must have exactly one HELP and one TYPE line.
	for _, name := range []string{
		"uforward_connections_total",
		"uforward_connection_failures_total",
		"uforward_active_connections",
		"uforward_bytes_total",
	} {
		if got := strings.Count(out, "# HELP "+name+" "); got != 1 {
			t.Errorf("%s: HELP lines = %d, want 1", name, got)
		}
		if got := strings.Count(out, "# TYPE "+name+" "); got != 1 {
			t.Errorf("%s: TYPE lines = %d, want 1", name, got)
		}
	}
}

func TestSummary(t *testing.T) {
	stats := &Stats{}
	stats.Connections.Store(10)
	stats.Failures.Store(1)
	stats.Active.Store(2)
	stats.BytesUp.Store(100)
	stats.BytesDown.Store(200)
	got := stats.Summary()
	want := "connections=10 failures=1 active=2 bytes_upstream=100 bytes_downstream=200"
	if got != want {
		t.Fatalf("Summary() = %q, want %q", got, want)
	}
}

func TestSummaryLoop(t *testing.T) {
	stats := &Stats{}
	stats.Connections.Store(5)
	var buf syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go runSummaryLoop(ctx, 10*time.Millisecond, stats, &buf)

	eventually(t, "summary printed", func() bool {
		return strings.Contains(buf.String(), "connections=5")
	})
}

// syncBuffer is a goroutine-safe bytes.Buffer for the summary-loop test.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// ---- argument parsing tests ------------------------------------------------

func TestParseArgsValid(t *testing.T) {
	cfg, err := parseArgs("uforward", []string{"8080", "db.internal:5432"}, io.Discard)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.listenAddr != ":8080" {
		t.Errorf("listenAddr = %q, want %q", cfg.listenAddr, ":8080")
	}
	if cfg.target != "db.internal:5432" {
		t.Errorf("target = %q, want %q", cfg.target, "db.internal:5432")
	}
	if cfg.metricsAddr != ":9090" {
		t.Errorf("metricsAddr = %q, want default %q", cfg.metricsAddr, ":9090")
	}
	if cfg.summaryInterval != 5*time.Minute {
		t.Errorf("summaryInterval = %v, want default 5m", cfg.summaryInterval)
	}
	if cfg.dialTimeout != 10*time.Second {
		t.Errorf("dialTimeout = %v, want default 10s", cfg.dialTimeout)
	}
}

func TestParseArgsWithFlags(t *testing.T) {
	cfg, err := parseArgs("uforward", []string{
		"-metrics-addr", "127.0.0.1:1234",
		"-summary-interval", "30s",
		"-dial-timeout", "1s",
		"9000", "example.com:443",
	}, io.Discard)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.listenAddr != ":9000" || cfg.target != "example.com:443" {
		t.Errorf("positional args wrong: %+v", cfg)
	}
	if cfg.metricsAddr != "127.0.0.1:1234" {
		t.Errorf("metricsAddr = %q", cfg.metricsAddr)
	}
	if cfg.summaryInterval != 30*time.Second {
		t.Errorf("summaryInterval = %v", cfg.summaryInterval)
	}
	if cfg.dialTimeout != time.Second {
		t.Errorf("dialTimeout = %v", cfg.dialTimeout)
	}
}

func TestParseArgsErrors(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"no args", nil},
		{"one arg", []string{"8080"}},
		{"three args", []string{"8080", "a:1", "extra"}},
		{"non-numeric port", []string{"abc", "host:1"}},
		{"port zero", []string{"0", "host:1"}},
		{"port too large", []string{"70000", "host:1"}},
		{"destination without port", []string{"8080", "hostonly"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseArgs("uforward", tc.args, io.Discard); err == nil {
				t.Fatalf("expected an error for args %v", tc.args)
			}
		})
	}
}

func TestParseArgsHelp(t *testing.T) {
	_, err := parseArgs("uforward", []string{"-h"}, io.Discard)
	if err != flag.ErrHelp {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
}
