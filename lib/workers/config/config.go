package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
)

// Config is what every worker reads from its environment.
type Config struct {
	TemporalAddress   string
	TemporalNamespace string
	TaskQueue         string
	HealthAddress     string
	// TLS is nil where the worker reaches Temporal in plaintext.
	TLS *TLS
}

// TLS names the files a worker proves itself to Temporal with, and the name
// Temporal's certificate must carry, TemporalAddress's host by default.
type TLS struct {
	CAPath     string
	CertPath   string
	KeyPath    string
	ServerName string
}

func FromEnv() (*Config, error) {
	c := &Config{
		TemporalAddress:   envOr("TEMPORAL_ADDRESS", "localhost:7233"),
		TemporalNamespace: envOr("TEMPORAL_NAMESPACE", "default"),
		TaskQueue:         os.Getenv("TEMPORAL_TASK_QUEUE"),
		HealthAddress:     envOr("HEALTH_CHECK_ADDRESS", ":8080"),
	}
	if c.TaskQueue == "" {
		return nil, errors.New("TEMPORAL_TASK_QUEUE is required")
	}
	var err error
	if c.TLS, err = tlsFromEnv(c.TemporalAddress); err != nil {
		return nil, err
	}
	return c, nil
}

func tlsFromEnv(address string) (*TLS, error) {
	t := TLS{
		CAPath:     os.Getenv("TEMPORAL_TLS_CA_PATH"),
		CertPath:   os.Getenv("TEMPORAL_TLS_CERT_PATH"),
		KeyPath:    os.Getenv("TEMPORAL_TLS_KEY_PATH"),
		ServerName: os.Getenv("TEMPORAL_TLS_SERVER_NAME"),
	}
	if t == (TLS{}) {
		return nil, nil
	}
	if t.CAPath == "" || t.CertPath == "" || t.KeyPath == "" {
		return nil, errors.New("TEMPORAL_TLS_CA_PATH, TEMPORAL_TLS_CERT_PATH and TEMPORAL_TLS_KEY_PATH are set together, and TEMPORAL_TLS_SERVER_NAME only beside them")
	}
	if t.ServerName == "" {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, fmt.Errorf("TEMPORAL_ADDRESS: %w", err)
		}
		t.ServerName = host
	}
	return &t, nil
}

// Config reads the files on every handshake, so a rotated cert or CA takes
// effect on the next connection. A nil t returns nil, which dials plaintext.
func (t *TLS) Config() *tls.Config {
	if t == nil {
		return nil
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: t.ServerName,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(t.CertPath, t.KeyPath)
			if err != nil {
				return nil, err
			}
			return &cert, nil
		},
		// Skips only the check against roots fixed at dial: verify makes it
		// against the CA file as it stands.
		InsecureSkipVerify: true,
		VerifyConnection:   t.verify,
	}
}

func (t *TLS) verify(state tls.ConnectionState) error {
	pem, err := os.ReadFile(t.CAPath)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("%s holds no PEM certificate", t.CAPath)
	}
	if len(state.PeerCertificates) == 0 {
		return errors.New("temporal presented no certificate")
	}
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	_, err = state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: t.ServerName})
	return err
}

// KubernetesConfig is read by the worker that holds cluster credentials.
// An empty KubeconfigPath means in-cluster credentials.
type KubernetesConfig struct {
	KubeconfigPath string
}

func KubernetesFromEnv() *KubernetesConfig {
	return &KubernetesConfig{KubeconfigPath: os.Getenv("KUBECONFIG")}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
