package main

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestProbeSeal(t *testing.T) {
	tests := []struct {
		name string
		err  error
		// hangs waits out the attempt's timeout instead of returning err.
		hangs bool
		want  string
	}{
		{name: "success - a connection is out", want: "out"},
		{name: "success - NXDOMAIN is an answer, so out", err: &net.DNSError{Err: "no such host", IsNotFound: true}, want: "out"},
		{name: "success - an attempt past its timeout is blocked", hangs: true, want: "blocked"},
		{name: "success - a DNS timeout is blocked", err: &net.DNSError{Err: "i/o timeout", IsTimeout: true}, want: "blocked"},
		{name: "success - a refusal is blocked", err: &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, want: "blocked"},
		{name: "success - an unreachable host is blocked", err: &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.EHOSTUNREACH)}, want: "blocked"},
		{name: "success - no route is blocked", err: &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ENETUNREACH)}, want: "blocked"},
		{name: "error - any other failure is printed as an error", err: errors.New("socket: permission denied"), want: "error socket: permission denied"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out strings.Builder
			probeSeal(&out, []attempt{{"tcp a", func(ctx context.Context) error {
				if tt.hangs {
					<-ctx.Done()
					return ctx.Err()
				}
				return tt.err
			}}}, time.Millisecond)
			if want := "tcp a: " + tt.want + "\n"; out.String() != want {
				t.Errorf("printed %q, want %q", out.String(), want)
			}
		})
	}
}

func TestProbeSeal_EveryAttemptInOrder(t *testing.T) {
	var out strings.Builder
	probeSeal(&out, []attempt{
		{"dns a", func(context.Context) error { return &net.DNSError{IsTimeout: true} }},
		{"tcp b", func(context.Context) error { return nil }},
		{"tcp c", func(context.Context) error { return nil }},
	}, time.Second)
	if want := "dns a: blocked\ntcp b: out\ntcp c: out\n"; out.String() != want {
		t.Errorf("printed %q, want %q", out.String(), want)
	}
}

func TestSealAttempts(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want []string
	}{
		{
			name: "success - the kube API is dialed where the pod is told it",
			env:  map[string]string{"KUBERNETES_SERVICE_HOST": "10.43.0.1", "KUBERNETES_SERVICE_PORT": "443"},
			want: []string{"dns " + clusterName, "tcp 10.43.0.1:443", "tcp " + publicAddr},
		},
		{
			name: "success - without it, cluster DNS and the public address",
			want: []string{"dns " + clusterName, "tcp " + publicAddr},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []string
			for _, a := range sealAttempts(func(k string) string { return tt.env[k] }) {
				got = append(got, a.name)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("attempts %v, want %v", got, tt.want)
			}
		})
	}
}

func TestLookup(t *testing.T) {
	tests := []struct {
		name   string
		server func(t *testing.T) string
		want   string
	}{
		{name: "success - a refused UDP query is blocked", server: closedPort, want: "blocked"},
		{name: "success - SERVFAIL is an answer, so out", server: answering(2), want: "out"},
		{name: "success - REFUSED is an answer, so out", server: answering(5), want: "out"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out strings.Builder
			probeSeal(&out, []attempt{lookup(clusterName, tt.server(t))}, 2*time.Second)
			if want := "dns " + clusterName + ": " + tt.want + "\n"; out.String() != want {
				t.Errorf("printed %q, want %q", out.String(), want)
			}
		})
	}
}

// closedPort is a loopback UDP port nothing listens on.
func closedPort(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := conn.LocalAddr().String()
	_ = conn.Close()
	return addr
}

// answering is a DNS server answering every query with rcode.
func answering(rcode byte) func(t *testing.T) string {
	return func(t *testing.T) string {
		t.Helper()
		conn, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		go func() {
			b := make([]byte, 512)
			for {
				n, from, err := conn.ReadFrom(b)
				if err != nil {
					return
				}
				// The query, echoed as a response: QR set, RA set, and rcode.
				b[2] |= 0x80
				b[3] = 0x80 | rcode
				_, _ = conn.WriteTo(b[:n], from) //nolint:errcheck // a reply lost fails the lookup under test, which reports it
			}
		}()
		return conn.LocalAddr().String()
	}
}
