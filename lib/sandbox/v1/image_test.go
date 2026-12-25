package sandbox

import (
	"bytes"
	"crypto/rand"
	be "encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"os"
	"strings"
	"testing"

	"go.temporal.io/sdk/testsuite"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

var (
	standard = &pb.ImageLimits{}
	highRes  = &pb.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
)

func TestFit(t *testing.T) {
	tests := []struct {
		name         string
		w, h         int
		limits       *pb.ImageLimits
		wantW, wantH int
	}{
		{name: "success - the guide's page is scaled under the standard limits", w: 1075, h: 1520, limits: standard, wantW: 924, wantH: 1307},
		{name: "success - zero fields are the standard tier's", w: 1075, h: 1520, limits: &pb.ImageLimits{LongEdge: 0, VisualTokens: 0}, wantW: 924, wantH: 1307},
		{name: "success - a nil limit is the standard tier's", w: 1075, h: 1520, wantW: 924, wantH: 1307},
		{name: "success - the guide's page is unchanged under the high-resolution limits", w: 1075, h: 1520, limits: highRes, wantW: 1075, wantH: 1520},
		{name: "success - an image within the limits is unchanged", w: 640, h: 480, limits: standard, wantW: 640, wantH: 480},
		{name: "success - the long edge limit binds a thin image", w: 4000, h: 100, limits: standard, wantW: 1568, wantH: 39},
		{name: "success - the token limit binds a square image", w: 1568, h: 1568, limits: standard, wantW: 1092, wantH: 1092},
		{name: "success - a field set alone leaves the other standard", w: 2000, h: 100, limits: &pb.ImageLimits{LongEdge: 1000}, wantW: 1000, wantH: 50},
		{name: "success - a sliver keeps one pixel", w: 100000, h: 1, limits: standard, wantW: 1568, wantH: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w, h := fit(tt.w, tt.h, tt.limits)
			if w != tt.wantW || h != tt.wantH {
				t.Errorf("got %dx%d, want %dx%d", w, h, tt.wantW, tt.wantH)
			}
		})
	}
}

func TestKindOf(t *testing.T) {
	tests := []struct {
		name      string
		head      string
		wantMedia string
		wantPDF   bool
	}{
		{name: "success - PNG", head: "\x89PNG\r\n\x1a\n\x00", wantMedia: "image/png"},
		{name: "success - JPEG", head: "\xff\xd8\xff\xe0", wantMedia: "image/jpeg"},
		{name: "success - GIF87a", head: "GIF87a\x01", wantMedia: "image/gif"},
		{name: "success - GIF89a", head: "GIF89a\x01", wantMedia: "image/gif"},
		{name: "success - WebP", head: "RIFF\x00\x00\x00\x00WEBPVP8 ", wantMedia: "image/webp"},
		{name: "success - a RIFF that is not WebP is neither", head: "RIFF\x00\x00\x00\x00WAVEfmt "},
		{name: "success - a PDF", head: "%PDF-1.7\n", wantPDF: true},
		{name: "success - text is neither", head: "hello world"},
		{name: "success - an empty head is neither", head: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			media, pdf := kindOf([]byte(tt.head))
			if media != tt.wantMedia || pdf != tt.wantPDF {
				t.Errorf("got %q, %v; want %q, %v", media, pdf, tt.wantMedia, tt.wantPDF)
			}
		})
	}
}

func TestSize(t *testing.T) {
	small := encodePNG(t, 640, 480)
	page := encodePNG(t, 1075, 1520)
	tests := []struct {
		name      string
		media     string
		data      []byte
		limits    *pb.ImageLimits
		wantMedia string
		wantW     int
		wantH     int
		wantKept  bool
		wantErr   bool
	}{
		{name: "success - within the limits keeps its bytes and format", media: "image/png", data: small, limits: standard, wantMedia: "image/png", wantW: 640, wantH: 480, wantKept: true},
		{name: "success - the page keeps its bytes under the high-resolution limits", media: "image/png", data: page, limits: highRes, wantMedia: "image/png", wantW: 1075, wantH: 1520, wantKept: true},
		{name: "success - the page is re-encoded as PNG at 924x1307 under the standard limits", media: "image/png", data: page, limits: standard, wantMedia: "image/png", wantW: 924, wantH: 1307},
		{name: "success - a scaled JPEG becomes a PNG", media: "image/jpeg", data: encodeJPEG(t, 400, 300), limits: &pb.ImageLimits{LongEdge: 200}, wantMedia: "image/png", wantW: 200, wantH: 150},
		{name: "error - an image whose header declares 50000x50000 is refused undecoded", media: "image/png", data: pngHeader(50000, 50000), limits: highRes, wantErr: true},
		{name: "error - a truncated image within the limits is refused too", media: "image/png", data: small[:len(small)/2], limits: standard, wantErr: true},
		{name: "error - bytes that are no image fail to decode", media: "image/png", data: []byte("\x89PNG\r\n\x1a\nnope"), limits: standard, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := size(tt.media, tt.data, tt.limits)
			if tt.wantErr {
				if err == nil {
					t.Fatal("want an error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.mediaType != tt.wantMedia || got.width != tt.wantW || got.height != tt.wantH {
				t.Errorf("got %s %dx%d, want %s %dx%d", got.mediaType, got.width, got.height, tt.wantMedia, tt.wantW, tt.wantH)
			}
			if kept := bytes.Equal(got.data, tt.data); kept != tt.wantKept {
				t.Errorf("bytes kept %v, want %v", kept, tt.wantKept)
			}
			cfg, _, err := image.DecodeConfig(bytes.NewReader(got.data))
			if err != nil || cfg.Width != tt.wantW || cfg.Height != tt.wantH {
				t.Errorf("the data decodes to %dx%d (%v), want %dx%d", cfg.Width, cfg.Height, err, tt.wantW, tt.wantH)
			}
		})
	}
}

func TestSized_Status(t *testing.T) {
	tests := []struct {
		name string
		in   sized
		lead string
		tail string
		want string
	}{
		{
			name: "success - scaled names both sizes",
			in:   sized{mediaType: "image/png", data: make([]byte, 183204), width: 924, height: 1307, fromWidth: 1075, fromHeight: 1520},
			want: "[image image/png 924x1307, scaled from 1075x1520, 183204 bytes]",
		},
		{
			name: "success - unscaled names its size",
			in:   sized{mediaType: "image/png", data: make([]byte, 18432), width: 640, height: 480, fromWidth: 640, fromHeight: 480},
			want: "[image image/png 640x480, 18432 bytes]",
		},
		{
			name: "success - a lead prefixes the kind",
			in:   sized{mediaType: "image/png", data: make([]byte, 1), width: 1, height: 1, fromWidth: 1, fromHeight: 1},
			lead: "page 3 of 12; ",
			want: "[page 3 of 12; image image/png 1x1, 1 bytes]",
		},
		{
			name: "success - a tail names the next call",
			in:   sized{mediaType: "image/png", data: make([]byte, 1), width: 1, height: 1, fromWidth: 1, fromHeight: 1},
			lead: "page 3 of 12; ",
			tail: `; next: read(path: "/w/d.pdf", page: 4)`,
			want: `[page 3 of 12; image image/png 1x1, 1 bytes; next: read(path: "/w/d.pdf", page: 4)]`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.in.status(tt.lead, tt.tail); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestActivities_ReadImage(t *testing.T) {
	gnuTools(t)
	noise := noisePNG(t, 1000, 1000) // about 3 MiB: past getChunk
	tests := []struct {
		name        string
		file        string
		data        []byte
		args        *pb.ReadArgs
		limits      *pb.ImageLimits
		wantOutput  string
		wantMedia   string
		wantW       int
		wantH       int
		wantKept    bool
		wantErrType string
		wantMessage string
	}{
		{
			name: "success - a 3 MiB PNG over the limits reads whole and comes back scaled", file: "n.png", data: noise, args: &pb.ReadArgs{Path: "n.png"},
			limits: &pb.ImageLimits{LongEdge: 100, VisualTokens: 100}, wantMedia: "image/png", wantW: 100, wantH: 100,
		},
		{
			name: "success - a small PNG reads unchanged", file: "s.png", data: encodePNG(t, 64, 48), args: &pb.ReadArgs{Path: "s.png"},
			limits: standard, wantMedia: "image/png", wantW: 64, wantH: 48, wantKept: true,
		},
		{
			name: "success - a page over the limits is scaled", file: "p.png", data: encodePNG(t, 1075, 1520), args: &pb.ReadArgs{Path: "p.png"},
			limits: standard, wantMedia: "image/png", wantW: 924, wantH: 1307,
		},
		{
			name: "success - an image whose base64 after scaling passes the budget is scaled to fit it", file: "n.png", data: noise, args: &pb.ReadArgs{Path: "n.png"},
			limits: standard, wantMedia: "image/png", wantW: -1, wantH: -1,
		},
		{
			name: "error - offset on a PDF is invalid", file: "d.pdf", data: []byte("%PDF-1.4\n"), args: &pb.ReadArgs{Path: "d.pdf", Offset: 1},
			wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "is a PDF; offset and limit read text, so call read with page",
		},
		{
			name: "error - a page on an image is invalid", file: "s.png", data: encodePNG(t, 8, 8), args: &pb.ReadArgs{Path: "s.png", Page: 1},
			wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "is an image; offset, limit and page read other kinds, so call read with the path alone",
		},
		{
			name: "error - other binary keeps the not-text refusal", file: "b.bin", data: binary(256), args: &pb.ReadArgs{Path: "b.bin"},
			wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "b.bin is not text; inspect it with run",
		},
		{
			name: "success - text reads as before", file: "t.txt", data: []byte("a\nb\n"), args: &pb.ReadArgs{Path: "t.txt"},
			wantOutput: "a\nb\n[lines 1-2 of 2]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			if err := os.WriteFile(tt.file, tt.data, 0o644); err != nil {
				t.Fatal(err)
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			pb.RegisterFilesActivities(env, a)
			val, err := env.ExecuteActivity(pb.ReadActivityName, &pb.ReadInput{Args: tt.args, Cwd: dir, ImageLimits: tt.limits})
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
			if tt.wantMedia == "" {
				if r.GetKind() != pb.ReadKind_READ_KIND_TEXT || r.GetOutput() != tt.wantOutput {
					t.Errorf("got %v %q, want text %q", r.GetKind(), r.GetOutput(), tt.wantOutput)
				}
				return
			}
			img := r.GetImage()
			if tt.wantW < 0 { // scaled to the budget: the size is the image's own
				if n := base64Len(len(img.GetData())); n > imageBudget || img.GetWidth() != img.GetHeight() || img.GetWidth() >= 1000 {
					t.Errorf("got %dx%d in %d base64 bytes, want a square scaled below 1000 within %d", img.GetWidth(), img.GetHeight(), n, imageBudget)
				}
				return
			}
			if r.GetKind() != pb.ReadKind_READ_KIND_IMAGE || img.GetMediaType() != tt.wantMedia || int(img.GetWidth()) != tt.wantW || int(img.GetHeight()) != tt.wantH {
				t.Errorf("got %v %s %dx%d, want image %s %dx%d", r.GetKind(), img.GetMediaType(), img.GetWidth(), img.GetHeight(), tt.wantMedia, tt.wantW, tt.wantH)
			}
			if kept := bytes.Equal(img.GetData(), tt.data); kept != tt.wantKept {
				t.Errorf("bytes kept %v, want %v", kept, tt.wantKept)
			}
			if r.GetLines() != nil || r.GetTruncated() || !strings.HasPrefix(r.GetOutput(), "[image "+tt.wantMedia) {
				t.Errorf("output %q, lines %v, truncated %v", r.GetOutput(), r.GetLines(), r.GetTruncated())
			}
		})
	}
}

func encodePNG(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, gradient(w, h)); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func encodeJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, gradient(w, h), nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// noisePNG is an incompressible PNG, so its bytes are about 3 bytes a pixel.
func noisePNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	if _, err := rand.Read(img.Pix); err != nil {
		t.Fatal(err)
	}
	for i := 3; i < len(img.Pix); i += 4 {
		img.Pix[i] = 0xff
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func gradient(w, h int) image.Image {
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.Set(x, y, color.NRGBA{uint8(x), uint8(y), uint8(x + y), 0xff})
		}
	}
	return img
}

// pngHeader is the signature, an IHDR declaring w x h, and no pixels.
func pngHeader(w, h uint32) []byte {
	ihdr := []byte{byte(w >> 24), byte(w >> 16), byte(w >> 8), byte(w), byte(h >> 24), byte(h >> 16), byte(h >> 8), byte(h), 8, 2, 0, 0, 0}
	var b bytes.Buffer
	b.WriteString("\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR")
	b.Write(ihdr)
	crc := crc32.NewIEEE()
	crc.Write([]byte("IHDR"))
	crc.Write(ihdr)
	b.Write(be.BigEndian.AppendUint32(nil, crc.Sum32()))
	return b.Bytes()
}

func TestSize_BudgetFit(t *testing.T) {
	const w, h = 800, 600
	noise := noisePNG(t, w, h)
	got, err := size("image/png", noise, highRes)
	if err != nil {
		t.Fatal(err)
	}
	if n := base64Len(len(got.data)); n > imageBudget {
		t.Errorf("got %d base64 bytes, over %d", n, imageBudget)
	}
	// The height is the width's, floored to a whole pixel: the aspect is kept.
	if got.height != got.width*h/w {
		t.Errorf("got %dx%d, want a height of %d for the aspect %dx%d", got.width, got.height, got.width*h/w, w, h)
	}
	// One more pixel on the long edge passes the budget: the size is the largest.
	src, _, err := image.Decode(bytes.NewReader(noise))
	if err != nil {
		t.Fatal(err)
	}
	nw, nh := got.width+1, (got.width+1)*h/w
	next, err := scalePNG(src, nw, nh)
	if err != nil {
		t.Fatal(err)
	}
	if n := base64Len(len(next)); n <= imageBudget {
		t.Errorf("%dx%d fits (%d base64 bytes), so %dx%d is not the largest", nw, nh, n, got.width, got.height)
	}
}

func TestSize_TooManyPixels(t *testing.T) {
	_, err := size("image/png", pngHeader(50000, 50000), highRes)
	var big tooManyPixels
	if !errors.As(err, &big) || big.w != 50000 {
		t.Errorf("got %v, want tooManyPixels", err)
	}
}
