package transcript

import (
	"context"
	"errors"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// ReadAll returns the whole conversation ref names, in order, from store: the
// messages up to the ref's length, each page verified against its hash. A
// caller outside the worker, such as a viewer holding a read-only credential,
// reads through it; it caches nothing, for it holds no worker's memory. An
// empty ref reads no messages.
func ReadAll(ctx context.Context, store ReadStore, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	return New(readOnly{store}, CacheBytes(0)).Read(ctx, ref)
}

// readOnly is a ReadStore that refuses every Put.
type readOnly struct{ ReadStore }

func (readOnly) Put(context.Context, string, []byte) error {
	return errors.New("transcript: store is read-only")
}
