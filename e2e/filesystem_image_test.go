//go:build integration

package e2e

import (
	"encoding/base64"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// stageFigures writes, in the sandbox, two noise PNGs (incompressible, so
// their size is their pixels') and a three-page PDF, each generated from
// fixed seeds and text.
const stageFigures = `mkdir -p /workspace/figs && cd /workspace/figs && python3 - <<'EOF'
import random, struct, zlib

def png(path, w, h, seed):
    rng = random.Random(seed)
    raw = b"".join(b"\0" + rng.getrandbits(8 * w * 3).to_bytes(w * 3, "big") for _ in range(h))
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)
    open(path, "wb").write(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))

png("small.png", 256, 192, 1)
png("large.png", 360, 270, 2)

objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
kids = []
for n in (1, 2, 3):
    page, content = 4 + 2 * (n - 1), 5 + 2 * (n - 1)
    kids.append("%d 0 R" % page)
    stream = ("BT /F1 32 Tf 20 90 Td (Page %d) Tj ET" % n).encode()
    objects.append(("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Resources << /Font << /F1 3 0 R >> >> /Contents %d 0 R >>" % content).encode())
    objects.append(b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream")
objects[1] = ("<< /Type /Pages /Kids [%s] /Count 3 >>" % " ".join(kids)).encode()
pdf, offsets = b"%PDF-1.4\n", []
for i, body in enumerate(objects, 1):
    offsets.append(len(pdf))
    pdf += b"%d 0 obj\n" % i + body + b"\nendobj\n"
xref = len(pdf)
pdf += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
pdf += b"".join(b"%010d 00000 n \n" % o for o in offsets)
pdf += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, xref)
open("doc.pdf", "wb").write(pdf)
EOF`

// The model's standard image limits: a long edge, and visual tokens of
// ceil(width/28) x ceil(height/28).
const (
	longEdge     = 1568
	visualTokens = 1568
	imageBudget  = 491520
)

func TestFilesystem_ReadsImagesIntoTheModel(t *testing.T) {
	t.Parallel()
	read := func(path string) harness.Reply { return harness.Call("read").With("path", path) }
	run := harness.New(t).Agent(
		harness.Sh(stageFigures),
		read("/workspace/figs/small.png"),
		read("/workspace/figs/doc.pdf").With("page", 2),
		read("/workspace/figs/large.png"),
		harness.Sh("echo still running"),
		harness.Done(),
	)
	outputs := run.ToolOutputs()
	if len(outputs) != 5 {
		t.Fatalf("the agent answered %d calls, not 5: %v", len(outputs), outputs)
	}
	if got := outputs[0]; got.GetError() {
		t.Fatalf("staging the figures failed: %s", got.GetOutput())
	}

	fits := func(t *testing.T, img *agentv1.Image) {
		t.Helper()
		w, h := int(img.GetWidth()), int(img.GetHeight())
		if w == 0 || h == 0 || max(w, h) > longEdge || (w+27)/28*((h+27)/28) > visualTokens {
			t.Errorf("the image is %dx%d, outside the model's limits", w, h)
		}
		if got := base64.StdEncoding.EncodedLen(len(img.GetData())); got > imageBudget {
			t.Errorf("the image is %d base64 bytes, past the budget of %d", got, imageBudget)
		}
	}

	t.Run("success - a figure's tool output carries its image", func(t *testing.T) {
		got := outputs[1]
		if got.GetError() {
			t.Fatalf("got error %q", got.GetOutput())
		}
		if want := regexp.MustCompile(`^\[image image/png 256x192, \d+ bytes\]$`); !want.MatchString(got.GetOutput()) {
			t.Errorf("got status %q", got.GetOutput())
		}
		img := got.GetImage()
		if img.GetMediaType() != "image/png" || img.GetWidth() != 256 || img.GetHeight() != 192 {
			t.Errorf("got image %s %dx%d, want image/png 256x192", img.GetMediaType(), img.GetWidth(), img.GetHeight())
		}
		if len(img.GetData()) == 0 {
			t.Error("the image has no data")
		}
		fits(t, img)
	})

	t.Run("success - page 2 of a PDF arrives as its rendered image", func(t *testing.T) {
		got := outputs[2]
		if got.GetError() {
			t.Fatalf("got error %q", got.GetOutput())
		}
		want := regexp.MustCompile(`^\[page 2 of 3; image image/png \d+x\d+, \d+ bytes; next: read\(path: "/workspace/figs/doc\.pdf", page: 3\)\]$`)
		if !want.MatchString(got.GetOutput()) {
			t.Errorf("got status %q", got.GetOutput())
		}
		if got.GetImage().GetMediaType() != "image/png" {
			t.Errorf("got media type %q, want image/png", got.GetImage().GetMediaType())
		}
		fits(t, got.GetImage())
	})

	t.Run("error - a read whose image would pass the budget is refused, and the run goes on", func(t *testing.T) {
		held := 0
		for _, out := range outputs[1:3] {
			held += base64.StdEncoding.EncodedLen(len(out.GetImage().GetData()))
		}
		got := outputs[3]
		if !got.GetError() || got.GetImage() != nil {
			t.Fatalf("got error %v, image %v; want a refusal with no image: %q", got.GetError(), got.GetImage(), got.GetOutput())
		}
		m := regexp.MustCompile(`^image budget exceeded: this context holds (\d+) of (\d+) base64 bytes of images and this one adds (\d+); read the text with run instead \(pdftotext for a PDF\)$`).FindStringSubmatch(got.GetOutput())
		if m == nil {
			t.Fatalf("got %q, not the budget refusal", got.GetOutput())
		}
		heldSaid, budget, adds := atoi(t, m[1]), atoi(t, m[2]), atoi(t, m[3])
		if heldSaid != held || budget != imageBudget {
			t.Errorf("the refusal says the context holds %d of %d; it holds %d of %d", heldSaid, budget, held, imageBudget)
		}
		if adds > imageBudget || held+adds <= imageBudget {
			t.Errorf("the refused image adds %d to %d held: it should fit the budget alone and pass it with the rest", adds, held)
		}
		if got := outputs[4]; got.GetError() || !strings.HasPrefix(got.GetOutput(), "still running\n") {
			t.Errorf("the run after the refusal got %q, error %v", got.GetOutput(), got.GetError())
		}
	})

	// The context only grows, so the last input the model read is the largest.
	last := run.Context()
	t.Logf("largest CallModel input: %d bytes of context, %d messages, %d base64 bytes of images",
		proto.Size(&agentv1.CallModelInput{Context: last}), len(last.GetMessages()), imageBase64(last))
}

func imageBase64(c *agentv1.Context) int {
	n := 0
	for _, m := range c.GetMessages() {
		for _, out := range m.GetToolOutputs() {
			n += base64.StdEncoding.EncodedLen(len(out.GetImage().GetData()))
		}
	}
	return n
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%q is not a number: %v", s, err)
	}
	return n
}
