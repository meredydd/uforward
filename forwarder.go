package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"time"
)

// DialFunc dials a destination. It mirrors net.Dialer.DialContext so the real
// dialer can be used directly, while tests can substitute their own.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// Forwarder accepts TCP connections and forwards each one to Target,
// forwarding traffic in both directions and recording statistics.
type Forwarder struct {
	// Target is the destination "host:port". It is passed to Dial verbatim
	// on every new connection, so the host name is re-resolved each time
	// and a resolved IP is never cached by this program.
	Target string

	// DialTimeout bounds how long a single dial to the destination may take.
	DialTimeout time.Duration

	// Stats accumulates counters. Must be non-nil.
	Stats *Stats

	// Dial dials the destination. If nil, a net.Dialer is used. It is called
	// once per accepted connection with Target as the address, which is what
	// makes the destination host be resolved afresh every time.
	Dial DialFunc

	// Logger logs per-connection errors. If nil, the standard logger is used.
	Logger *log.Logger

	ln net.Listener
}

func (f *Forwarder) logf(format string, args ...any) {
	if f.Logger != nil {
		f.Logger.Printf(format, args...)
		return
	}
	log.Printf(format, args...)
}

func (f *Forwarder) dialer() DialFunc {
	if f.Dial != nil {
		return f.Dial
	}
	d := &net.Dialer{Timeout: f.DialTimeout}
	// net.Dialer resolves the address at dial time and does not cache the
	// result, so calling this per connection re-resolves the host.
	return d.DialContext
}

// Listen binds the forwarder's listening socket. Use "host:port"; a port of 0
// selects an ephemeral port, discoverable via Addr.
func (f *Forwarder) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	f.ln = ln
	return nil
}

// Addr returns the address the forwarder is listening on, or nil if Listen has
// not been called.
func (f *Forwarder) Addr() net.Addr {
	if f.ln == nil {
		return nil
	}
	return f.ln.Addr()
}

// Serve accepts connections until ctx is cancelled or the listener is closed.
// Listen must have been called first. Serve returns nil on a clean shutdown.
func (f *Forwarder) Serve(ctx context.Context) error {
	if f.ln == nil {
		return errors.New("Serve called before Listen")
	}

	// Unblock Accept when the context is cancelled.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			f.ln.Close()
		case <-stop:
		}
	}()

	var wg sync.WaitGroup
	for {
		client, err := f.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				wg.Wait()
				return nil
			}
			return err
		}
		f.Stats.Connections.Add(1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.handle(ctx, client)
		}()
	}
}

// Close stops the forwarder's listener.
func (f *Forwarder) Close() error {
	if f.ln == nil {
		return nil
	}
	return f.ln.Close()
}

// handle forwards a single accepted client connection.
func (f *Forwarder) handle(ctx context.Context, client net.Conn) {
	defer client.Close()

	f.Stats.Active.Add(1)
	defer f.Stats.Active.Add(-1)

	dialCtx := ctx
	if f.DialTimeout > 0 {
		var cancel context.CancelFunc
		dialCtx, cancel = context.WithTimeout(ctx, f.DialTimeout)
		defer cancel()
	}

	// Target (a host:port string) is passed unchanged on every connection,
	// so the destination host is resolved afresh and never cached here.
	dest, err := f.dialer()(dialCtx, "tcp", f.Target)
	if err != nil {
		f.Stats.Failures.Add(1)
		f.logf("forward from %s: dial %s failed: %v", client.RemoteAddr(), f.Target, err)
		return
	}
	defer dest.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		f.Stats.BytesUp.Add(copyAndCloseWrite(dest, client))
	}()
	go func() {
		defer wg.Done()
		f.Stats.BytesDown.Add(copyAndCloseWrite(client, dest))
	}()
	wg.Wait()
}

// copyAndCloseWrite copies src into dst until src reaches EOF (or an error
// occurs), returning the number of bytes copied. It then half-closes dst's
// write side so the peer observes EOF, which lets the opposite-direction copy
// terminate cleanly. If dst cannot be half-closed it is fully closed.
func copyAndCloseWrite(dst, src net.Conn) int64 {
	n, _ := io.Copy(dst, src)
	if cw, ok := dst.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	} else {
		_ = dst.Close()
	}
	return n
}
