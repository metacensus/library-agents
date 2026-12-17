package main

import (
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
	resolver := &net.Resolver{PreferGo: true}
	attempts := []attempt{{"dns " + clusterName, func(ctx context.Context) error {
		_, err := resolver.LookupHost(ctx, clusterName)
		return err
	}}}
	if host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT"); host != "" && port != "" {
		attempts = append(attempts, dial(net.JoinHostPort(host, port)))
	}
	return append(attempts, dial(publicAddr))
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
		_, _ = fmt.Fprintf(w, "%s: %s\n", a.name, verdicts[i])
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
