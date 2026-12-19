package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

// listEntries counts the entries under $p to depth $2 whose name matches $4,
// entering no directory the rest of its args match, then prints a line each,
// cut to $3 bytes. A path that is no directory lists as its own entry.
const listEntries = `[ -e "$p" ] || exit 10
[ -r "$p" ] || exit 12
name=%P min=1
[ -d "$p" ] || name=%f min=0
mapfile -d '' e < <(find -H "$p" -mindepth $min -maxdepth "$2" \( -type d \( "${@:5}" \) -prune -o -true \) -name "$4" \
	\( -type l -printf "%y %s $name -> %l\0" -o -printf "%y %s $name\0" \) | LC_ALL=C sort -z -t ' ' -k3)
printf '%s\0' ${#e[@]}
[ ${#e[@]} = 0 ] || printf '%s\n' "${e[@]}" | head -c "$3"`

func (a *Activities) List(ctx context.Context, input *pb.ListInput) (*pb.ListResult, error) {
	l := newList(input.GetArgs())
	abs, out, err := a.script(ctx, "list", input.GetCwd(), input.GetArgs().GetPath(), nil, listEntries, l.args()...)
	if err != nil {
		return nil, err
	}
	return l.result(abs, out)
}

type list struct {
	depth uint32
	glob  string
}

func newList(args *pb.ListArgs) list {
	// find takes no depth past MaxInt32.
	return list{depth: min(max(args.GetDepth(), 1), math.MaxInt32), glob: args.GetGlob()}
}

func (l list) args() []string {
	args := []string{strconv.FormatUint(uint64(l.depth), 10), strconv.Itoa(bound.TextCeiling + 1), cmp.Or(l.glob, "*")}
	for i, dir := range pruned {
		if i > 0 {
			args = append(args, "-o")
		}
		args = append(args, "-name", dir)
	}
	return args
}

// result is what listEntries printed of abs.
func (l list) result(abs string, out []byte) (*pb.ListResult, error) {
	count, text := field(out)
	total, err := strconv.ParseUint(count, 10, 32)
	if err != nil {
		return nil, internal("list counted %q entries", count)
	}
	kept, cut := bound.WholeLines(text)
	status := []string{plural(total, "entry", "entries")}
	if cut {
		status = []string{
			fmt.Sprintf("%d of %d entries", bytes.Count(kept, []byte("\n")), total),
			fmt.Sprintf("cut at %d KiB", bound.TextCeiling>>10),
			l.narrower(abs),
		}
	}
	if l.depth > 1 {
		status = append(status, "not entered: "+strings.Join(pruned, ", "))
	}
	return &pb.ListResult{
		Output:    bound.WithStatus(strings.ToValidUTF8(string(kept), ""), status...),
		Path:      abs,
		Entries:   uint32(total),
		Truncated: cut,
	}, nil
}

func (l list) narrower(abs string) string {
	if l.depth == 1 {
		return "narrow with glob"
	}
	call := fmt.Sprintf("narrower: list(path: %q, depth: %d", abs, l.depth-1)
	if l.glob != "" {
		call += fmt.Sprintf(", glob: %q", l.glob)
	}
	return call + ")"
}
