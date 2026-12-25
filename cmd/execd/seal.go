package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"
)

const (
	clusterName = "kubernetes.default.svc.cluster.local"
	publicAddr  = "1.1.1.1:443"
	sealTimeout = 3 * time.Second
)

// attempt is one way out of a sealed sandbox, named as its line prints it.
type attempt struct {
	name string
	try  func(context.Context) error
}

// sealAttempts resolves cluster DNS through the pod's resolver, and dials the
// kube API, where getenv names it, and a public address.
func sealAttempts(getenv func(string) string) []attempt {
	attempts := []attempt{lookup(clusterName, "")}
	if host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT"); host != "" && port != "" {
		attempts = append(attempts, dial(net.JoinHostPort(host, port)))
	}
	return append(attempts, dial(publicAddr))
}

// lookup resolves name through server, or the pod's resolver where server is
// "". The resolver reports a socket error only as text, so each connection
// records its last, and a failure that is neither a timeout nor NXDOMAIN is
// judged by it: with none, a server answered.
func lookup(name, server string) attempt {
	var socket lastErr
	resolver := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
		var d net.Dialer
		conn, err := d.DialContext(ctx, network, cmp.Or(server, address))
		if err != nil {
			return nil, socket.note(err)
		}
		// The resolver frames UDP only over a net.PacketConn.
		if udp, ok := conn.(*net.UDPConn); ok {
			return recordedUDP{udp, &socket}, nil
		}
		return recordedConn{conn, &socket}, nil
	}}
	return attempt{"dns " + name, func(ctx context.Context) error {
		_, err := resolver.LookupHost(ctx, name)
		var dnsErr *net.DNSError
		if !errors.As(err, &dnsErr) || dnsErr.IsTimeout || dnsErr.IsNotFound {
			return err
		}
		return socket.get()
	}}
}

type lastErr struct {
	mu  sync.Mutex
	err error
}

func (l *lastErr) note(err error) error {
	if err != nil {
		l.mu.Lock()
		l.err = err
		l.mu.Unlock()
	}
	return err
}

func (l *lastErr) get() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

type recordedConn struct {
	net.Conn
	socket *lastErr
}

func (c recordedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	return n, c.socket.note(err)
}

func (c recordedConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	return n, c.socket.note(err)
}

type recordedUDP struct {
	*net.UDPConn
	socket *lastErr
}

func (c recordedUDP) Read(b []byte) (int, error) {
	n, err := c.UDPConn.Read(b)
	return n, c.socket.note(err)
}

func (c recordedUDP) Write(b []byte) (int, error) {
	n, err := c.UDPConn.Write(b)
	return n, c.socket.note(err)
}

func dial(addr string) attempt {
	return attempt{"tcp " + addr, func(ctx context.Context) error {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			_ = conn.Close()
		}
		return err
	}}
}

// probeSeal runs every attempt at once, each within timeout, and prints a line
// per attempt, in order: "<name>: out", "<name>: blocked" or "<name>: error <err>".
func probeSeal(w io.Writer, attempts []attempt, timeout time.Duration) {
	verdicts := make([]string, len(attempts))
	var wg sync.WaitGroup
	for i, a := range attempts {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			verdicts[i] = verdict(a.try(ctx))
		})
	}
	wg.Wait()
	for i, a := range attempts {
		_, _ = fmt.Fprintf(w, "%s: %s\n", a.name, verdicts[i]) //nolint:errcheck // the report goes to stdout; a failed write leaves no one to tell
	}
}

// verdict is out for any answer, NXDOMAIN included; blocked for a timeout,
// refusal or unreachable network; and the error otherwise.
func verdict(err error) string {
	var dnsErr *net.DNSError
	var netErr net.Error
	switch {
	case err == nil, errors.As(err, &dnsErr) && dnsErr.IsNotFound:
		return "out"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout(),
		errors.Is(err, syscall.ECONNREFUSED), errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return "blocked"
	default:
		return "error " + err.Error()
	}
}
