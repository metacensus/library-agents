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

// stageFigures writes, in the sandbox, a noise PNG of about 45 KB
// (incompressible, so its size is its pixels') and a three-page PDF whose
// pages each render to 1000x1000 with a 1000x300 band of noise, about 900 KB,
// each generated from fixed seeds and text.
const stageFigures = `mkdir -p /workspace/figs && cd /workspace/figs && python3 - <<'EOF'
import random, struct, zlib

def noise(w, h, seed):
    rng = random.Random(seed)
    return [rng.getrandbits(8 * w * 3).to_bytes(w * 3, "big") for _ in range(h)]

def png(path, w, h, seed):
    raw = b"".join(b"\0" + row for row in noise(w, h, seed))
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)
    open(path, "wb").write(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(raw)) + chunk(b"IEND", b""))

png("small.png", 128, 120, 1)

# A 480-point page renders at pdftoppm's 150 dpi to 1000 pixels; the band is
# drawn a pixel to a sample across its top 144 points.
band = zlib.compress(b"".join(noise(1000, 300, 2)))
objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    b"<< /Type /XObject /Subtype /Image /Width 1000 /Height 300 /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /FlateDecode /Length %d >>\nstream\n" % len(band) + band + b"\nendstream"]
kids = []
for n in (1, 2, 3):
    page, content = 5 + 2 * (n - 1), 6 + 2 * (n - 1)
    kids.append("%d 0 R" % page)
    stream = ("q 480 0 0 144 0 336 cm /Im1 Do Q BT /F1 32 Tf 20 90 Td (Page %d) Tj ET" % n).encode()
    objects.append(("<< /Type /Page /Parent 2 0 R /MediaBox [0 0 480 480] /Resources << /Font << /F1 3 0 R >> /XObject << /Im1 4 0 R >> >> /Contents %d 0 R >>" % content).encode())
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
		read("/workspace/figs/doc.pdf").With("page", 3),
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
	figure := base64.StdEncoding.EncodedLen(len(outputs[1].GetImage().GetData()))

	t.Run("success - a figure's tool output carries its image", func(t *testing.T) {
		got := outputs[1]
		if got.GetError() {
			t.Fatalf("got error %q", got.GetOutput())
		}
		if want := regexp.MustCompile(`^\[image image/png 128x120, \d+ bytes\]$`); !want.MatchString(got.GetOutput()) {
			t.Errorf("got status %q", got.GetOutput())
		}
		img := got.GetImage()
		if img.GetMediaType() != "image/png" || img.GetWidth() != 128 || img.GetHeight() != 120 {
			t.Errorf("got image %s %dx%d, want image/png 128x120", img.GetMediaType(), img.GetWidth(), img.GetHeight())
		}
		if len(img.GetData()) == 0 {
			t.Error("the image has no data")
		}
		fits(t, img)
	})

	t.Run("success - a page read after the figure is scaled to fit what is left", func(t *testing.T) {
		got := outputs[2]
		if got.GetError() {
			t.Fatalf("got error %q", got.GetOutput())
		}
		m := regexp.MustCompile(`^\[page 2 of 3; image image/png (\d+)x(\d+), scaled from (\d+)x(\d+), \d+ bytes; next: read\(path: "/workspace/figs/doc\.pdf", page: 3\)\]$`).FindStringSubmatch(got.GetOutput())
		if m == nil {
			t.Fatalf("got status %q, not a page scaled for the budget", got.GetOutput())
		}
		w, from := atoi(t, m[1]), atoi(t, m[3])
		img := got.GetImage()
		page := base64.StdEncoding.EncodedLen(len(img.GetData()))
		t.Logf("the page arrived at %dx%d, scaled from %sx%s, in %d base64 bytes beside the figure's %d", w, atoi(t, m[2]), m[3], m[4], page, figure)
		if img.GetMediaType() != "image/png" || w >= from || w < 512 {
			t.Errorf("got %s %d wide from %d; want a PNG scaled down to no less than 512", img.GetMediaType(), w, from)
		}
		if figure+page > imageBudget {
			t.Errorf("the page adds %d to the figure's %d, past the budget of %d", page, figure, imageBudget)
		}
		fits(t, img)
	})

	t.Run("error - a page that fits what is left only below 512 pixels is refused, and the run goes on", func(t *testing.T) {
		held := imageBase64(&agentv1.Context{Messages: []*agentv1.Message{{ToolOutputs: outputs[1:3]}}})
		got := outputs[3]
		if !got.GetError() || got.GetImage() != nil {
			t.Fatalf("got error %v, image %v; want a refusal with no image: %q", got.GetError(), got.GetImage(), got.GetOutput())
		}
		m := regexp.MustCompile(`^/workspace/figs/doc\.pdf: it fits the (\d+) base64 bytes of images this context has left at no size with a long edge of 512 pixels or more; read the text with run instead \(pdftotext for a PDF\)$`).FindStringSubmatch(got.GetOutput())
		if m == nil {
			t.Fatalf("got %q, not the budget refusal", got.GetOutput())
		}
		if left := atoi(t, m[1]); left != imageBudget-held {
			t.Errorf("the refusal says %d is left; the context holds %d of %d", left, held, imageBudget)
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
