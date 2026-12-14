package sandbox

import (
	"context"
	"strconv"

	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// getChunk is half execd's 1 MiB output buffer, so no read of a chunk drops.
const getChunk = 512 << 10

// sizeFile refuses all but a readable regular file at $p, and prints its size.
const sizeFile = `[ -e "$p" ] || exit 10
[ -d "$p" ] && exit 11
[ -r "$p" ] || exit 12
[ -f "$p" ] || exit 17
printf '%s' "$(($(wc -c < "$p")))"`

// chunk prints $3 bytes of file $1 from byte $2, counted from 1.
const chunk = `exec 2>/dev/null; tail -c "+$2" -- "$1" | head -c "$3"`

// RegisterFileActivities registers PutFile and GetFile, which a Handle reaches.
func RegisterFileActivities(w worker.Worker, activities *Activities) {
	pb.RegisterFileTransfersActivities(w, activities)
}

func (a *Activities) PutFile(ctx context.Context, input *pb.PutFileInput) (*pb.PutFileResult, error) {
	if err := handle.TooLarge(input.GetPath(), len(input.GetData())); err != nil {
		return nil, err
	}
	abs, _, err := a.script(ctx, "put", "", input.GetPath(), input.GetData(), writeFile)
	if err != nil {
		return nil, err
	}
	return &pb.PutFileResult{Path: abs}, nil
}

// GetFile reads in chunks, each its own process, as execd's buffer holds less
// than a whole file and its path.
func (a *Activities) GetFile(ctx context.Context, input *pb.GetFileInput) (*pb.GetFileResult, error) {
	abs, out, err := a.script(ctx, "get", "", input.GetPath(), nil, sizeFile)
	if err != nil {
		return nil, err
	}
	size, err := strconv.Atoi(string(out))
	if err != nil {
		return nil, internal("get sized %s at %q", abs, out)
	}
	if err := handle.TooLarge(abs, size); err != nil {
		return nil, err
	}
	data := make([]byte, 0, size)
	for from := 0; from < size; from += getChunk {
		step := "get/" + strconv.Itoa(from)
		part, exit, err := a.Exec(ctx, step, "", nil, "bash", "-c", chunk, "bash", abs, strconv.Itoa(from+1), strconv.Itoa(getChunk))
		if err != nil {
			return nil, err
		}
		if err := exitError(step, exit, abs); err != nil {
			return nil, err
		}
		data = append(data, part...)
	}
	if len(data) != size {
		return nil, internal("%s changed while get read it", abs)
	}
	return &pb.GetFileResult{Path: abs, Data: data}, nil
}
