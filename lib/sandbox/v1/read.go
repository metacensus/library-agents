package sandbox

import (
	"context"
	"fmt"
	"strconv"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

// readText refuses all but a text file, prints its line count as a field,
// then runs sed program $2 over it, cut to $3 bytes.
const readText = readable + `grep -qaxvP '[^\x00]*' -- "$p"
[ $? = 1 ] || exit 13
printf '%s\0' "$(grep -c '' -- "$p")"
sed -n "$2" -- "$p" | head -c "$3"`

// head prints the file's size, a field, then its first 16 bytes.
const head = readable + `printf '%s\0' "$(($(wc -c < "$p")))"
head -c 16 -- "$p"`

// Read judges the file's kind from its head, then reads it as text, an image
// or a PDF page.
func (a *Activities) Read(ctx context.Context, input *pb.ReadInput) (*pb.ReadResult, error) {
	r := newRead(input.GetArgs())
	path := input.GetArgs().GetPath()
	abs, out, err := a.script(ctx, "read/head", input.GetCwd(), path, nil, head)
	if err != nil {
		return nil, err
	}
	count, first := field(out)
	total, err := strconv.Atoi(count)
	if err != nil {
		return nil, internal("read sized %s at %q", abs, count)
	}
	mediaType, pdf := kindOf(first)
	switch {
	case pdf:
		return a.readPDF(ctx, abs, input.GetArgs().GetPage(), total, input.GetImageLimits())
	case mediaType != "":
		if args := input.GetArgs(); args.GetPage() != 0 || args.GetOffset() != 0 || args.GetLimit() != 0 {
			return nil, refuse("CODE_INVALID_ARGUMENT", "%s is an image; offset, limit and page read other kinds, so call read with the path alone", abs)
		}
		return a.readImage(ctx, abs, mediaType, total, input.GetImageLimits())
	}
	if input.GetArgs().GetPage() != 0 {
		return nil, refuse("CODE_INVALID_ARGUMENT", "%s is text; page reads a PDF, so call read with offset and limit", abs)
	}
	abs, out, err = a.script(ctx, "read", input.GetCwd(), path, nil, readText, r.program(), strconv.Itoa(bound.TextCeiling+1))
	if err != nil {
		return nil, err
	}
	return r.result(abs, out)
}

// readPDF reads page of the PDF at abs, total bytes long, as an image scaled
// to limits. It refuses until the PDF page read is built.
func (a *Activities) readPDF(ctx context.Context, abs string, page uint32, total int, limits *pb.ImageLimits) (*pb.ReadResult, error) {
	return nil, refuse("CODE_FAILED_PRECONDITION", "reading a PDF page needs pdftoppm and pdfinfo, which this sandbox lacks")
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
	if err := bound.InRange(r.first, total, abs); err != nil {
		return nil, refuse("CODE_OUT_OF_RANGE", "%v", err)
	}
	output, last, cut := bound.Page(text, r.first, total, func(offset uint64) string { return r.next(abs, offset) })
	lines := &pb.Lines{Total: uint32(total)}
	if last >= r.first {
		lines.First, lines.Last = uint32(r.first), uint32(last)
	}
	return &pb.ReadResult{Output: output, Path: abs, Lines: lines, Truncated: cut, Kind: pb.ReadKind_READ_KIND_TEXT}, nil
}

func (r read) next(abs string, offset uint64) string {
	call := fmt.Sprintf("next: read(path: %q, offset: %d", abs, offset)
	if r.limit > 0 {
		call += fmt.Sprintf(", limit: %d", r.limit)
	}
	return call + ")"
}
