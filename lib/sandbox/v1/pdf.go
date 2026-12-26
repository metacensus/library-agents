package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"time"

	"go.temporal.io/sdk/activity"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// pdfPages checks Poppler is installed, then prints the page count of the PDF
// at $p.
const pdfPages = `command -v pdfinfo >/dev/null && command -v pdftoppm >/dev/null || exit 20
out=$(pdfinfo "$p" 2>/dev/null) || exit 21
printf '%s' "$out" | awk '/^Pages:/ { n = $2 } END { printf "%s", n }'`

// pdfRender renders page $2 of the PDF at $p to a PNG in a new directory, and
// prints that directory, a field, then the PNG's name and its size.
const pdfRender = `d=$(mktemp -d) || exit 1
trap '[ $? = 0 ] || rm -rf "$d"' EXIT
pdftoppm -f "$2" -l "$2" -png "$p" "$d/page" 2>/dev/null || exit 21
f=$(ls "$d") && n=$(wc -c < "$d/$f") || exit 1
printf '%s\0%s\0%s' "$d" "$f" "$((n))"`

// readPDF reads page of the PDF at abs as an image scaled to limits and to
// budget.
func (a *Activities) readPDF(ctx context.Context, abs string, page uint32, limits *pb.ImageLimits, budget int) (*pb.ReadResult, error) {
	out, err := a.pdfScript(ctx, "read/pages", abs, pdfPages)
	if err != nil {
		return nil, err
	}
	pages, err := strconv.Atoi(string(out))
	if err != nil || pages < 1 {
		return nil, internal("pdfinfo counted %q pages of %s", out, abs)
	}
	switch {
	case page == 0:
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s has %s; call read with page 1 to %d, or run pdftotext for its text", abs, plural(uint64(pages), "page", "pages"), pages)
	case int(page) > pages:
		return nil, refuse("CODE_OUT_OF_RANGE", "page %d is past the last of %s", page, plural(uint64(pages), "page", "pages"))
	}
	out, err = a.pdfScript(ctx, "read/render", abs, pdfRender, strconv.Itoa(int(page)))
	if err != nil {
		return nil, err
	}
	dir, rest := field(out)
	name, count := field(rest)
	defer func() {
		// The call's context may have ended; the directory goes all the same.
		rm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, _, err := a.Exec(rm, "read/remove", "", nil, "rm", "-rf", dir); err != nil {
			activity.GetLogger(ctx).Warn("the page's render was not removed", "dir", dir, "error", err)
		}
	}()
	total, err := strconv.Atoi(string(count))
	if err != nil {
		return nil, internal("read sized page %d of %s at %q", page, abs, count)
	}
	if total > maxImageFile {
		return nil, refuse("CODE_FAILED_PRECONDITION", "page %d of %s renders to %d bytes, over the %d an image read takes; read its text with run (pdftotext for a PDF)", page, abs, total, maxImageFile)
	}
	var data bytes.Buffer
	data.Grow(total)
	if err := a.chunks(ctx, "read/page", dir+"/"+name, int64(total), &data); err != nil {
		return nil, err
	}
	s, err := sizeFetched(abs, "image/png", data.Bytes(), limits, budget)
	if err != nil {
		return nil, err
	}
	var next string
	if int(page) < pages {
		next = fmt.Sprintf("; next: read(path: %q, page: %d)", abs, page+1)
	}
	lead := fmt.Sprintf("page %d of %d; ", page, pages)
	return &pb.ReadResult{Output: s.status(lead, next), Path: abs, Kind: pb.ReadKind_READ_KIND_PDF, Image: s.image(), Pages: uint32(pages)}, nil
}

// pdfScript runs body over the PDF at abs, its args from $2, and returns what
// it printed. Exits 20 and 21 are Poppler missing and a PDF it cannot read.
func (a *Activities) pdfScript(ctx context.Context, step, abs, body string, args ...string) ([]byte, error) {
	out, exit, err := a.Exec(ctx, step, "", nil, append([]string{"bash", "-c", "p=$1\n" + body, "bash", abs}, args...)...)
	switch {
	case err != nil:
		return nil, err
	case exit == 20:
		return nil, refuse("CODE_FAILED_PRECONDITION", "reading a PDF page needs pdftoppm and pdfinfo, which this sandbox lacks")
	case exit == 21:
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s is not a PDF that can be rendered; inspect it with run", abs)
	}
	return out, exitError(step, exit, abs)
}
