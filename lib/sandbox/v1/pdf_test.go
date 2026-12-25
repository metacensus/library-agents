package sandbox

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// poppler skips without pdftoppm and pdfinfo on PATH, and fails in CI: the
// sandbox image has them.
func poppler(t *testing.T) {
	t.Helper()
	gnuTools(t)
	for _, tool := range []string{"pdftoppm", "pdfinfo"} {
		if _, err := exec.LookPath(tool); err != nil {
			if os.Getenv("CI") != "" {
				t.Fatalf("%v: the sandbox image has Poppler", err)
			}
			t.Skipf("%v", err)
		}
	}
}

// testPDF is a PDF of pages pages, each w x h points, drawn with rects random
// colored rectangles, titled title. It holds no text, so what it renders to
// does not depend on the fonts the machine has.
func testPDF(pages int, w, h float64, rects int, title string) []byte {
	rng := rand.New(rand.NewPCG(1, 2))
	var objs []string
	objs = append(objs, "<< /Type /Catalog /Pages 2 0 R >>")
	kids := make([]string, pages)
	for i := range pages {
		kids[i] = fmt.Sprintf("%d 0 R", 3+2*i)
	}
	objs = append(objs, fmt.Sprintf("<< /Type /Pages /Kids [%s] /Count %d >>", strings.Join(kids, " "), pages))
	for i := range pages {
		var s strings.Builder
		for range rects {
			fmt.Fprintf(&s, "%.2f %.2f %.2f rg %.1f %.1f %.1f %.1f re f\n",
				rng.Float64(), rng.Float64(), rng.Float64(), rng.Float64()*w, rng.Float64()*h, 1+rng.Float64()*20, 1+rng.Float64()*20)
		}
		objs = append(objs,
			fmt.Sprintf("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 %g %g] /Contents %d 0 R >>", w, h, 4+2*i),
			fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", s.Len(), s.String()))
	}
	objs = append(objs, fmt.Sprintf("<< /Title (%s) >>", title))
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, len(objs))
	for i, o := range objs {
		offsets[i] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, o)
	}
	xref := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(objs)+1)
	for _, o := range offsets {
		fmt.Fprintf(&b, "%010d 00000 n \n", o)
	}
	fmt.Fprintf(&b, "trailer\n<< /Size %d /Root 1 0 R /Info %d 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(objs)+1, len(objs), xref)
	return b.Bytes()
}

// withoutPoppler puts PATH on a directory linking every tool but Poppler's.
func withoutPoppler(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	for _, d := range filepath.SplitList(os.Getenv("PATH")) {
		entries, err := os.ReadDir(d)
		if err != nil { // a PATH entry that is no directory holds no tool
			continue
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "pdf") {
				continue
			}
			// A tool on two PATH entries is linked once.
			if err := os.Symlink(filepath.Join(d, e.Name()), filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, fs.ErrExist) {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("PATH", dir)
}

func TestActivities_ReadPDF(t *testing.T) {
	poppler(t)
	letter := testPDF(3, 612, 792, 50, "Letter")
	// A title holding a line that reads as a Pages field.
	pretender := testPDF(3, 612, 792, 0, `a\nPages: 5`)
	tests := []struct {
		name        string
		data        []byte
		args        *pb.ReadArgs
		noPoppler   bool
		wantOutput  string
		wantTail    string
		wantErrType string
		wantMessage string
	}{
		{
			name: "success - a page reads as its image, the status line naming the next call", data: letter, args: &pb.ReadArgs{Path: "d.pdf", Page: 2},
			wantOutput: "[page 2 of 3; image image/png 952x1233, scaled from 1275x1650, ",
			wantTail:   `; next: read(path: "%s/d.pdf", page: 3)]`,
		},
		{
			name: "success - the last page names no next call", data: letter, args: &pb.ReadArgs{Path: "d.pdf", Page: 3},
			wantOutput: "[page 3 of 3; image image/png 952x1233, scaled from 1275x1650, ",
			wantTail:   "",
		},
		{
			name: "error - a title's Pages line does not count the pages", data: pretender, args: &pb.ReadArgs{Path: "d.pdf", Page: 4},
			wantErrType: "CODE_OUT_OF_RANGE", wantMessage: "page 4 is past the last of 3 pages",
		},
		{
			name: "error - no page names the page count and the call", data: letter, args: &pb.ReadArgs{Path: "d.pdf"},
			wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "d.pdf has 3 pages; call read with page 1 to 3, or run pdftotext for its text",
		},
		{
			name: "error - a page past the last is out of range", data: letter, args: &pb.ReadArgs{Path: "d.pdf", Page: 4},
			wantErrType: "CODE_OUT_OF_RANGE", wantMessage: "page 4 is past the last of 3 pages",
		},
		{
			name: "error - a head with no PDF behind it", data: []byte("%PDF-1.4\n"), args: &pb.ReadArgs{Path: "d.pdf", Page: 1},
			wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "d.pdf is not a PDF that can be rendered; inspect it with run",
		},
		{
			name: "error - Poppler missing names it", data: letter, args: &pb.ReadArgs{Path: "d.pdf", Page: 1}, noPoppler: true,
			wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "reading a PDF page needs pdftoppm and pdfinfo, which this sandbox lacks",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := workspace(t)
			t.Chdir(dir)
			if err := os.WriteFile("d.pdf", tt.data, 0o644); err != nil {
				t.Fatal(err)
			}
			a := newExecd(t)
			if tt.noPoppler {
				withoutPoppler(t)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			pb.RegisterFilesActivities(env, a)
			val, err := env.ExecuteActivity(pb.ReadActivityName, &pb.ReadInput{Args: tt.args, Cwd: dir})
			if tt.wantErrType != "" {
				err = unW(err, dir)
				if err == nil || !strings.Contains(err.Error(), tt.wantMessage) || !strings.Contains(err.Error(), tt.wantErrType) {
					t.Errorf("want %q containing %q, got %v", tt.wantErrType, tt.wantMessage, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var r *pb.ReadResult
			if err := val.Get(&r); err != nil {
				t.Fatal(err)
			}
			tail := strings.ReplaceAll(tt.wantTail, "%s", dir)
			if r.GetKind() != pb.ReadKind_READ_KIND_PDF || r.GetPages() != 3 || !strings.HasPrefix(r.GetOutput(), tt.wantOutput) ||
				!strings.HasSuffix(r.GetOutput(), tail) || (tail == "" && strings.Contains(r.GetOutput(), "next:")) {
				t.Errorf("got %v, %d pages, %q; want %q ... %q", r.GetKind(), r.GetPages(), r.GetOutput(), tt.wantOutput, tail)
			}
			if r.GetImage().GetMediaType() != "image/png" || r.GetLines() != nil || r.GetTruncated() {
				t.Errorf("got image %s, lines %v, truncated %v", r.GetImage().GetMediaType(), r.GetLines(), r.GetTruncated())
			}
			left, err := filepath.Glob(os.TempDir() + "/tmp.*/page*")
			if err != nil {
				t.Fatal(err)
			}
			if len(left) != 0 {
				t.Errorf("the render is left at %v", left)
			}
		})
	}
}

// A 17 x 22 in page renders at 2550x3300, past the high-resolution tier's
// 4,784 visual tokens: the read scales it to those limits, and its base64
// stays within imageBudget.
func TestActivities_ReadPDF_HighResolution(t *testing.T) {
	poppler(t)
	dir := workspace(t)
	t.Chdir(dir)
	if err := os.WriteFile("big.pdf", testPDF(1, 1224, 1584, 1500, "Plan"), 0o644); err != nil {
		t.Fatal(err)
	}
	a := newExecd(t)
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	pb.RegisterFilesActivities(env, a)
	read := func(limits *pb.ImageLimits) *pb.Image {
		t.Helper()
		val, err := env.ExecuteActivity(pb.ReadActivityName, &pb.ReadInput{Args: &pb.ReadArgs{Path: "big.pdf", Page: 1}, Cwd: dir, ImageLimits: limits})
		if err != nil {
			t.Fatal(err)
		}
		var r *pb.ReadResult
		if err := val.Get(&r); err != nil {
			t.Fatal(err)
		}
		return r.GetImage()
	}
	for _, tt := range []struct {
		name   string
		limits *pb.ImageLimits
	}{{"high-resolution", highRes}, {"standard", standard}} {
		img := read(tt.limits)
		n := base64Len(len(img.GetData()))
		t.Logf("%s: %dx%d, %d base64 bytes", tt.name, img.GetWidth(), img.GetHeight(), n)
		if n > imageBudget {
			t.Errorf("%s: %d base64 bytes, over %d", tt.name, n, imageBudget)
		}
		if max(img.GetWidth(), img.GetHeight()) < 900 {
			t.Errorf("%s: %dx%d is under 900 pixels on the long edge, too small to read", tt.name, img.GetWidth(), img.GetHeight())
		}
	}
}
