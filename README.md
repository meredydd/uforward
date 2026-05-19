# A TCP forwarder

`uforward` listens on a local port and forwards every connection to a
destination host:port, copying traffic both ways. The destination host is
re-resolved on every connection (unlike `rinetd`). Shuts down cleanly on
SIGINT/SIGTERM.

Usage: uforward [options] <listen-port> <destination-host:port>

Options:
* `-metrics-addr 0.0.0.0:9999`: Expose a Prometheus-compatible metrics endpoint
* `-summary-interval 2s`: Print summary statistics on stdout
* `-dial-timeout 10s`: Time limit for connecting to the destination

Metrics (at `<metrics-addr>/metrics`): `uforward_connections_total`,
`uforward_connection_failures_total`, `uforward_active_connections`,
`uforward_bytes_total{direction="upstream|downstream"}`.


## LLM disclosure

This codebase is built with Claude but has been code-reviewed and is intended
for production use if you happen to have my very specific problem.

