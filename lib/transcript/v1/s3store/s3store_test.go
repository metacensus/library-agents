package s3store_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
)

func TestNewRefusesAnEndpointThatIsNotASchemeAndHost(t *testing.T) {
	for _, endpoint := range []string{"minio", "ftp://minio:9000", "http://minio:9000/bucket", "https://minio?x=1", "http://user:pass@minio"} {
		_, err := s3store.New(s3store.Config{Endpoint: endpoint, Bucket: "b"})
		require.Error(t, err, endpoint)
	}
}

func TestNewTakesAnEndpointOfASchemeAndHost(t *testing.T) {
	for _, endpoint := range []string{"http://minio:9000", "https://s3.example.com/"} {
		_, err := s3store.New(s3store.Config{Endpoint: endpoint, Bucket: "b"})
		require.NoError(t, err, endpoint)
	}
}

func TestNewRefusesOneStaticKeyAlone(t *testing.T) {
	for _, c := range []s3store.Config{{AccessKeyID: "id"}, {SecretAccessKey: "secret"}} {
		c.Endpoint, c.Bucket = "http://minio:9000", "b"
		_, err := s3store.New(c)
		require.Error(t, err)
	}
}
