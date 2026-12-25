package sandbox

import (
	"bytes"
	"context"
	"fmt"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

// writeFile refuses a directory, prints whether $p is replaced or created as
// a field, then makes its parents and writes stdin over it in place.
const writeFile = `[ -d "$p" ] && exit 11
[ -e "$p" ] && printf 'replaced\0' || printf 'created\0'
mkdir -p -- "$(dirname -- "$p")" && cat > "$p" || exit 15`

func (a *Activities) Write(ctx context.Context, input *pb.WriteInput) (*pb.WriteResult, error) {
	content := []byte(input.GetArgs().GetContent())
	abs, out, err := a.script(ctx, "write", input.GetCwd(), input.GetArgs().GetPath(), bytes.NewReader(content), writeFile)
	if err != nil {
		return nil, err
	}
	change, _ := field(out)
	return &pb.WriteResult{
		Output:  bound.WithStatus("", change+" "+abs, fmt.Sprintf("%d bytes", len(content))),
		Path:    abs,
		Bytes:   uint32(len(content)),
		Created: change == "created",
	}, nil
}
