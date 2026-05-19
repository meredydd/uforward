package main

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Stats holds the runtime counters for the forwarder. All fields are safe for
// concurrent use.
//
// Direction terminology:
//
//	upstream   = bytes flowing from the client towards the destination
//	downstream = bytes flowing from the destination back to the client
type Stats struct {
	// Connections is the total number of client connections accepted.
	Connections atomic.Int64
	// Failures is the total number of connections that could not be
	// forwarded because dialing the destination failed.
	Failures atomic.Int64
	// Active is the number of connections currently being forwarded.
	Active atomic.Int64
	// BytesUp is the total bytes copied from clients to the destination.
	BytesUp atomic.Int64
	// BytesDown is the total bytes copied from the destination to clients.
	BytesDown atomic.Int64
}

// Snapshot is a point-in-time, race-free copy of the counters.
type Snapshot struct {
	Connections int64
	Failures    int64
	Active      int64
	BytesUp     int64
	BytesDown   int64
}

// Snapshot reads all counters. Individual reads are atomic; the set as a whole
// is only approximately consistent, which is fine for reporting.
func (s *Stats) Snapshot() Snapshot {
	return Snapshot{
		Connections: s.Connections.Load(),
		Failures:    s.Failures.Load(),
		Active:      s.Active.Load(),
		BytesUp:     s.BytesUp.Load(),
		BytesDown:   s.BytesDown.Load(),
	}
}

// Summary returns a single-line human-readable summary of the counters,
// suitable for periodic logging to standard output.
func (s *Stats) Summary() string {
	v := s.Snapshot()
	return fmt.Sprintf(
		"connections=%d failures=%d active=%d bytes_upstream=%d bytes_downstream=%d",
		v.Connections, v.Failures, v.Active, v.BytesUp, v.BytesDown,
	)
}

// metricsContentType is the Prometheus text exposition format content type.
const metricsContentType = "text/plain; version=0.0.4; charset=utf-8"

// WritePrometheus writes the counters in the Prometheus text exposition
// format (version 0.0.4), which is directly scrapeable by Prometheus.
func (s *Stats) WritePrometheus(w io.Writer) (err error) {
	v := s.Snapshot()

	write := func(format string, args ...any) {
		if err != nil {
			return
		}
		_, err = fmt.Fprintf(w, format, args...)
	}

	write("# HELP uforward_connections_total Total client connections accepted.\n")
	write("# TYPE uforward_connections_total counter\n")
	write("uforward_connections_total %d\n", v.Connections)

	write("# HELP uforward_connection_failures_total Total connections that failed to reach the destination.\n")
	write("# TYPE uforward_connection_failures_total counter\n")
	write("uforward_connection_failures_total %d\n", v.Failures)

	write("# HELP uforward_active_connections Connections currently being forwarded.\n")
	write("# TYPE uforward_active_connections gauge\n")
	write("uforward_active_connections %d\n", v.Active)

	write("# HELP uforward_bytes_total Total bytes forwarded, by direction.\n")
	write("# TYPE uforward_bytes_total counter\n")
	write("uforward_bytes_total{direction=\"upstream\"} %d\n", v.BytesUp)
	write("uforward_bytes_total{direction=\"downstream\"} %d\n", v.BytesDown)

	return err
}
