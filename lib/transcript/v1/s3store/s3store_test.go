package s3store_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
)

func TestNewRefusesAnEndpointThatIsNotAURL(t *testing.T) {
	_, err := s3store.New(s3store.Config{Endpoint: "minio", Bucket: "b"})
	require.Error(t, err)
}
