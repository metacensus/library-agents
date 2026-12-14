package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestFromEnv_TLS(t *testing.T) {
	paths := map[string]string{"TEMPORAL_TLS_CA_PATH": "/tls/ca.crt", "TEMPORAL_TLS_CERT_PATH": "/tls/tls.crt", "TEMPORAL_TLS_KEY_PATH": "/tls/tls.key"}
	with := func(extra map[string]string) map[string]string {
		env := map[string]string{}
		for _, m := range []map[string]string{paths, extra} {
			for k, v := range m {
				env[k] = v
			}
		}
		return env
	}
	tests := []struct {
		name    string
		env     map[string]string
		want    *TLS
		wantErr string
	}{
		{name: "success - with no TEMPORAL_TLS_*, the worker dials plaintext", env: map[string]string{}},
		{
			name: "success - the three paths, checking TEMPORAL_ADDRESS's host by default",
			env:  with(map[string]string{"TEMPORAL_ADDRESS": "temporal.example:7233"}),
			want: &TLS{CAPath: "/tls/ca.crt", CertPath: "/tls/tls.crt", KeyPath: "/tls/tls.key", ServerName: "temporal.example"},
		},
		{
			name: "success - TEMPORAL_TLS_SERVER_NAME overrides the host",
			env:  with(map[string]string{"TEMPORAL_ADDRESS": "192.0.2.1:7233", "TEMPORAL_TLS_SERVER_NAME": "temporal.example"}),
			want: &TLS{CAPath: "/tls/ca.crt", CertPath: "/tls/tls.crt", KeyPath: "/tls/tls.key", ServerName: "temporal.example"},
		},
		{name: "error - a path missing", env: with(map[string]string{"TEMPORAL_TLS_KEY_PATH": ""}), wantErr: "set together"},
		{name: "error - a server name with no paths", env: map[string]string{"TEMPORAL_TLS_SERVER_NAME": "temporal.example"}, wantErr: "set together"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("TEMPORAL_TASK_QUEUE", "q")
			for _, key := range []string{"TEMPORAL_ADDRESS", "TEMPORAL_TLS_CA_PATH", "TEMPORAL_TLS_CERT_PATH", "TEMPORAL_TLS_KEY_PATH", "TEMPORAL_TLS_SERVER_NAME"} {
				t.Setenv(key, "")
			}
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			got, err := FromEnv()
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.TLS, tt.want) {
				t.Errorf("got %+v, want %+v", got.TLS, tt.want)
			}
		})
	}
}

func TestTLS_Config(t *testing.T) {
	if (*TLS)(nil).Config() != nil {
		t.Fatal("a nil TLS dials with a TLS config")
	}
	ca, other := newCA(t), newCA(t)
	server := ca.issue(t, "temporal.example")
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{server}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				if conn.(*tls.Conn).Handshake() == nil {
					_, _ = conn.Write([]byte("ok"))
				}
			}()
		}
	}()

	dir := t.TempDir()
	files := &TLS{CAPath: filepath.Join(dir, "ca.crt"), CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key"), ServerName: "temporal.example"}
	// One Config across every handshake, as a client keeps it across reconnects.
	config := files.Config()
	dial := func() error {
		conn, err := tls.Dial("tcp", listener.Addr().String(), config)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		// Under TLS 1.3 the server's verdict on the client's cert arrives with its first write.
		_, err = conn.Read(make([]byte, 2))
		return err
	}

	tests := []struct {
		name       string
		ca         *authority
		client     *authority
		serverName string
		wantErr    bool
	}{
		{name: "error - a CA that did not sign the server's cert", ca: other, client: ca, serverName: "temporal.example", wantErr: true},
		{name: "success - the CA file rewritten takes effect on the next handshake", ca: ca, client: ca, serverName: "temporal.example"},
		{name: "error - a client cert the server does not trust", ca: ca, client: other, serverName: "temporal.example", wantErr: true},
		{name: "success - the cert files rewritten take effect on the next handshake", ca: ca, client: ca, serverName: "temporal.example"},
		{name: "error - a server name the server's cert does not carry", ca: ca, client: ca, serverName: "other.example", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.ca.writeCA(t, files.CAPath)
			tt.client.writeIssued(t, files.CertPath, files.KeyPath, "worker")
			files.ServerName = tt.serverName
			if err := dial(); (err != nil) != tt.wantErr {
				t.Errorf("dial: %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

type authority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newCA(t *testing.T) *authority {
	t.Helper()
	key := newKey(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &authority{cert: cert, key: key}
}

func (a *authority) issue(t *testing.T, name string) tls.Certificate {
	t.Helper()
	certPEM, keyPEM := a.issuePEM(t, name)
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert
}

func (a *authority) issuePEM(t *testing.T, name string) (certPEM, keyPEM []byte) {
	t.Helper()
	key := newKey(t)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func (a *authority) writeCA(t *testing.T, path string) {
	t.Helper()
	write(t, path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.cert.Raw}))
}

func (a *authority) writeIssued(t *testing.T, certPath, keyPath, name string) {
	t.Helper()
	certPEM, keyPEM := a.issuePEM(t, name)
	write(t, certPath, certPEM)
	write(t, keyPath, keyPEM)
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func write(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}
