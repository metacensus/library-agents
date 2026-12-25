//go:build integration

package e2e

import (
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestObjectStore_HoldsItsBuckets(t *testing.T) {
	t.Parallel()
	store := harness.New(t).ObjectStore()
	if store.Endpoint == "" {
		t.Fatal("the store has no endpoint")
	}
	for _, bucket := range store.Buckets {
		if _, err := store.MC(t.Context(), "stat", "local/"+bucket); err != nil {
			t.Errorf("bucket %q: %v", bucket, err)
		}
	}
	if len(store.Buckets) != 2 {
		t.Errorf("buckets = %v, want transcripts and data", store.Buckets)
	}
}
