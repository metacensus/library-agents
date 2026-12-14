//go:build integration

package harness

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/modules/k3s"

	"github.com/metacensus/library-agents/lib/workers/config"
)

const (
	// tlsSecret holds the sidecars' CA, cert and key in sandboxNamespace.
	tlsSecret = "temporal-tls"
	// tlsServerName is the one name the proxy's cert carries, so every client
	// checks it by name rather than by the address it dials.
	tlsServerName = "temporal.e2e"
	// MutualTLSLabel is the label SANDBOX_POD_LABELS gives mutualTLSNamespace's
	// pods.
	MutualTLSLabel = "e2e.example/temporal"
)

// credentials are one CA, the proxy's cert, and the cert every mutual TLS client
// presents, the workers' read from client's files.
type credentials struct {
	ca, proxyCert, proxyKey, clientCert, clientKey []byte
	client                                         *config.TLS
}

func newCredentials(dir string) (*credentials, error) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "e2e CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, err
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, err
	}
	// Each subject differs from the CA's: OpenSSL takes a cert whose subject
	// is its issuer for self-signed.
	issue := func(serial int64, subject string, usage x509.ExtKeyUsage, names ...string) (cert, key []byte, err error) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return nil, nil, err
		}
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: subject}, DNSNames: names,
			NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		}, ca, &k.PublicKey, caKey)
		if err != nil {
			return nil, nil, err
		}
		keyDER, err := x509.MarshalECPrivateKey(k)
		if err != nil {
			return nil, nil, err
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), nil
	}
	c := &credentials{ca: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})}
	if c.proxyCert, c.proxyKey, err = issue(2, tlsServerName, x509.ExtKeyUsageServerAuth, tlsServerName); err != nil {
		return nil, err
	}
	if c.clientCert, c.clientKey, err = issue(3, "e2e client", x509.ExtKeyUsageClientAuth); err != nil {
		return nil, err
	}
	c.client = &config.TLS{CAPath: filepath.Join(dir, "ca.crt"), CertPath: filepath.Join(dir, "tls.crt"), KeyPath: filepath.Join(dir, "tls.key"), ServerName: tlsServerName}
	for path, data := range map[string][]byte{c.client.CAPath: c.ca, c.client.CertPath: c.clientCert, c.client.KeyPath: c.clientKey} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// proxyFiles configure nginx to pass gRPC to Temporal at temporalPod, only
// from a client presenting a cert the CA signed. Its timeouts outlast a long poll.
func (c *credentials) proxyFiles(temporalPod string) []testcontainers.ContainerFile {
	conf := `events {}
# Info, so a refused client cert says why.
error_log /dev/stderr info;
http {
  server {
    listen 7233 ssl;
    http2 on;
    ssl_certificate /etc/nginx/tls/server.crt;
    ssl_certificate_key /etc/nginx/tls/server.key;
    ssl_client_certificate /etc/nginx/tls/ca.crt;
    ssl_verify_client on;
    client_max_body_size 0;
    location / {
      grpc_pass grpc://` + temporalPod + `:7233;
      grpc_read_timeout 10m;
      grpc_send_timeout 10m;
    }
  }
}
`
	file := func(path string, data []byte) testcontainers.ContainerFile {
		return testcontainers.ContainerFile{Reader: bytes.NewReader(data), ContainerFilePath: path, FileMode: 0o644}
	}
	return []testcontainers.ContainerFile{
		file("/etc/nginx/nginx.conf", []byte(conf)),
		file("/etc/nginx/tls/ca.crt", c.ca),
		file("/etc/nginx/tls/server.crt", c.proxyCert),
		file("/etc/nginx/tls/server.key", c.proxyKey),
	}
}

// createSecret puts the client's files in tlsSecret, which the sidecars of
// mutualTLSNamespace's sandboxes mount.
func (c *credentials) createSecret(ctx context.Context, cluster *k3s.K3sContainer) error {
	b64 := base64.StdEncoding.EncodeToString
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: %s
  namespace: %s
data:
  ca.crt: %s
  tls.crt: %s
  tls.key: %s
`, tlsSecret, sandboxNamespace, b64(c.ca), b64(c.clientCert), b64(c.clientKey))
	code, reader, err := cluster.Exec(ctx, []string{"sh", "-c", "kubectl apply -f - <<'EOF'\n" + manifest + "EOF"}, exec.Multiplexed())
	if err != nil {
		return err
	}
	out, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("creating %s exited %d:\n%s", tlsSecret, code, out)
	}
	return nil
}
