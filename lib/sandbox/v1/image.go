package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/gif" // registers GIF for Decode, its first frame
	_ "image/jpeg"
	"image/png"
	"strconv"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

const (
	// imageBudget is the base64 bytes of images one context holds; the
	// sidecar refuses a single image past it, so no result passes Temporal's
	// payload limit.
	imageBudget = 491520

	// maxImageFile is the largest image file read, in bytes.
	maxImageFile = 32 << 20

	// maxImagePixels is the most pixels an image may declare, 64 megapixels,
	// checked before it is decoded.
	maxImagePixels = 64_000_000

	// standardLimit is a zero ImageLimits field: the standard tier's long edge
	// in pixels, and its visual tokens.
	standardLimit = 1568

	// tokenSide is the pixels a visual token spans on each edge.
	tokenSide = 28
)

// kindOf judges a file's kind from its head: its media type if it is an
// image, pdf if it begins %PDF-, and neither for what else.
func kindOf(head []byte) (mediaType string, pdf bool) {
	switch {
	case bytes.HasPrefix(head, []byte("\x89PNG\r\n\x1a\n")):
		return "image/png", false
	case bytes.HasPrefix(head, []byte("\xff\xd8\xff")):
		return "image/jpeg", false
	case bytes.HasPrefix(head, []byte("GIF87a")), bytes.HasPrefix(head, []byte("GIF89a")):
		return "image/gif", false
	case len(head) >= 12 && bytes.HasPrefix(head, []byte("RIFF")) && bytes.Equal(head[8:12], []byte("WEBP")):
		return "image/webp", false
	case bytes.HasPrefix(head, []byte("%PDF-")):
		return "", true
	}
	return "", false
}

// fit returns the edges of a w x h image scaled by the largest factor at
// which the long edge is within limits.LongEdge and the visual tokens within
// limits.VisualTokens, each edge floored to whole pixels. A zero limit is the
// standard tier's. An image within both keeps its size.
func fit(w, h int, limits *pb.ImageLimits) (int, int) {
	edge, tokens := int(limits.GetLongEdge()), int(limits.GetVisualTokens())
	if edge == 0 {
		edge = standardLimit
	}
	if tokens == 0 {
		tokens = standardLimit
	}
	within := func(w, h int) bool {
		return max(w, h) <= edge && ceilDiv(w, tokenSide)*ceilDiv(h, tokenSide) <= tokens
	}
	if within(w, h) {
		return w, h
	}
	// The floored edges grow with the factor, so the largest factor that holds
	// is found by bisection.
	scaled := func(s float64) (int, int) {
		return max(int(float64(w)*s), 1), max(int(float64(h)*s), 1)
	}
	lo, hi := 0.0, 1.0
	for range 64 {
		mid := (lo + hi) / 2
		if sw, sh := scaled(mid); within(sw, sh) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return scaled(lo)
}

func ceilDiv(a, b int) int { return (a + b - 1) / b }

// sized is an image as the model takes it in.
type sized struct {
	mediaType     string
	data          []byte
	width, height int
	// fromWidth and fromHeight are the original's pixels.
	fromWidth, fromHeight int
}

func (s sized) scaled() bool { return s.width != s.fromWidth || s.height != s.fromHeight }

// status is the line an image result's output holds, prefixed by lead.
func (s sized) status(lead string) string {
	size := fmt.Sprintf("%dx%d", s.width, s.height)
	if s.scaled() {
		size += fmt.Sprintf(", scaled from %dx%d", s.fromWidth, s.fromHeight)
	}
	return fmt.Sprintf("[%simage %s %s, %d bytes]", lead, s.mediaType, size, len(s.data))
}

func (s sized) image() *pb.Image {
	return &pb.Image{MediaType: s.mediaType, Width: uint32(s.width), Height: uint32(s.height), Data: s.data}
}

// tooManyPixels is the error of an image declaring more than maxImagePixels.
type tooManyPixels struct{ w, h int }

func (e tooManyPixels) Error() string {
	return fmt.Sprintf("it is %dx%d pixels, over the %d an image read takes", e.w, e.h, maxImagePixels)
}

// size scales data, an image of mediaType, to limits: within them it keeps its
// bytes and format; over them it is resampled and re-encoded as PNG.
func size(mediaType string, data []byte, limits *pb.ImageLimits) (sized, error) {
	cfg, _, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return sized{}, err
	}
	if int64(cfg.Width)*int64(cfg.Height) > maxImagePixels {
		return sized{}, tooManyPixels{cfg.Width, cfg.Height}
	}
	// Every image is decoded, so a broken one never reaches the model.
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return sized{}, err
	}
	w, h := fit(cfg.Width, cfg.Height, limits)
	out := sized{mediaType: mediaType, data: data, width: w, height: h, fromWidth: cfg.Width, fromHeight: cfg.Height}
	if !out.scaled() {
		return out, nil
	}
	dst := image.NewNRGBA(image.Rect(0, 0, w, h))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, src.Bounds(), draw.Src, nil)
	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return sized{}, err
	}
	out.mediaType, out.data = "image/png", buf.Bytes()
	return out, nil
}

// base64Len is the base64 length of n bytes.
func base64Len(n int) int { return 4 * ceilDiv(n, 3) }

// overBudget refuses an image whose base64 passes imageBudget, naming the text
// route: run, with pdftotext for a PDF.
func overBudget(name string, s sized, pdf bool) error {
	n := base64Len(len(s.data))
	if n <= imageBudget {
		return nil
	}
	route := "run"
	if pdf {
		route = "run (pdftotext for a PDF)"
	}
	return refuse("CODE_FAILED_PRECONDITION", "%s is %d base64 bytes after scaling to %dx%d, over the image budget of %d; read its text with %s instead",
		name, n, s.width, s.height, imageBudget, route)
}

// readImage reads the image of size bytes at abs in ranges under execd's
// buffer, and returns it scaled to limits.
func (a *Activities) readImage(ctx context.Context, abs, mediaType string, total int, limits *pb.ImageLimits) (*pb.ReadResult, error) {
	if total > maxImageFile {
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s is %d bytes, over the %d an image read takes; inspect it with run", abs, total, maxImageFile)
	}
	data, err := a.fetch(ctx, "read", abs, total)
	if err != nil {
		return nil, err
	}
	s, err := size(mediaType, data, limits)
	var big tooManyPixels
	if errors.As(err, &big) {
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s: %v; inspect it with run", abs, err)
	}
	if err != nil {
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s is not an image that can be decoded (%v); inspect it with run", abs, err)
	}
	if err := overBudget(abs, s, false); err != nil {
		return nil, err
	}
	return &pb.ReadResult{Output: s.status(""), Path: abs, Kind: pb.ReadKind_READ_KIND_IMAGE, Image: s.image()}, nil
}

// fetch reads the total bytes of the file at abs in chunks, each its own
// process, as execd's buffer holds less than a whole file.
func (a *Activities) fetch(ctx context.Context, step, abs string, total int) ([]byte, error) {
	data := make([]byte, 0, total)
	for from := 0; from < total; from += getChunk {
		name := step + "/" + strconv.Itoa(from)
		part, exit, err := a.Exec(ctx, name, "", nil, "bash", "-c", chunk, "bash", abs, strconv.Itoa(from+1), strconv.Itoa(getChunk))
		if err != nil {
			return nil, err
		}
		if err := exitError(name, exit, abs); err != nil {
			return nil, err
		}
		data = append(data, part...)
	}
	if len(data) != total {
		return nil, internal("%s changed while read read it", abs)
	}
	return data, nil
}
