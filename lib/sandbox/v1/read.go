package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// readText refuses all but a text file, prints its line count as a field,
// then runs sed program $2 over it, cut to $3 bytes.
const readText = readable + `grep -qaxvP '[^\x00]*' -- "$p"
[ $? = 1 ] || exit 13
printf '%s\0' "$(grep -c '' -- "$p")"
sed -n "$2" -- "$p" | head -c "$3"`

func (a *Activities) Read(ctx context.Context, input *pb.ReadInput) (*pb.ReadResult, error) {
	r := newRead(input.GetArgs())
	abs, out, err := a.script(ctx, "read", input.GetCwd(), input.GetArgs().GetPath(), nil, readText, r.program(), strconv.Itoa(textCeiling+1))
	if err != nil {
		return nil, err
	}
	return r.result(abs, out)
}

type read struct {
	first, limit uint64
}

func newRead(args *pb.ReadArgs) read {
	return read{first: uint64(max(args.GetOffset(), 1)), limit: uint64(args.GetLimit())}
}

// program prints the lines asked for, quitting on the line past them: a quit
// on the file's last line would end it in a newline it lacks.
func (r read) program() string {
	if r.limit == 0 {
		return fmt.Sprintf("%d,$p", r.first)
	}
	last := r.first + r.limit - 1
	return fmt.Sprintf("%d,%dp;%dq", r.first, last, last+1)
}

// result is what readText printed of abs.
func (r read) result(abs string, out []byte) (*pb.ReadResult, error) {
	count, text := field(out)
	total, err := strconv.ParseUint(count, 10, 32)
	if err != nil {
		return nil, internal("read counted %q lines", count)
	}
	if r.first > max(total, 1) {
		return nil, refuse("CODE_OUT_OF_RANGE", "offset %d is past line %d, the last of %s", r.first, total, abs)
	}
	output, lines, cut := Page(text, r.first, total, func(offset uint64) string { return r.next(abs, offset) })
	return &pb.ReadResult{Output: output, Path: abs, Lines: lines, Truncated: cut}, nil
}

// Page keeps the whole lines of text, line first on of total, within the text
// ceiling, under a status line whose next, where lines are left, is the call
// reading on from offset.
func Page(text []byte, first, total uint64, next func(offset uint64) string) (output string, lines *pb.Lines, cut bool) {
	kept, cut := wholeLines(text)
	lone := cut && len(kept) == 0
	if lone {
		kept = text[:textCeiling]
	}
	// A line left unended is the file's last, or the lone one cut.
	n := uint64(bytes.Count(kept, []byte("\n")))
	if len(kept) > 0 && kept[len(kept)-1] != '\n' {
		n++
	}
	last := first + n - 1
	lines = &pb.Lines{Total: uint32(total)}
	status := []string{"empty"}
	if n > 0 {
		lines.First, lines.Last = uint32(first), uint32(last)
		status[0] = fmt.Sprintf("lines %d-%d of %d", first, last, total)
	}
	switch {
	case lone:
		status = append(status, fmt.Sprintf("line %d cut at %d KiB", first, textCeiling>>10))
	case cut:
		status = append(status, fmt.Sprintf("cut at %d KiB", textCeiling>>10))
	}
	if n > 0 && last < total {
		status = append(status, next(last+1))
	}
	return withStatus(strings.ToValidUTF8(string(kept), ""), status...), lines, cut
}

func (r read) next(abs string, offset uint64) string {
	call := fmt.Sprintf("next: read(path: %q, offset: %d", abs, offset)
	if r.limit > 0 {
		call += fmt.Sprintf(", limit: %d", r.limit)
	}
	return call + ")"
}
