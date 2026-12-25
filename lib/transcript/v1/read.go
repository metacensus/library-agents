package transcript

import (
	"context"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// ReadAll returns the whole conversation ref names, in order, from store: the
// messages up to the ref's length, each page verified against its hash. A
// caller outside the worker, such as a viewer holding a read-only credential,
// reads through it; it caches nothing, for it holds no worker's memory. An
// empty ref reads no messages.
func ReadAll(ctx context.Context, store Store, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	return New(store, CacheBytes(0)).Read(ctx, ref)
}
