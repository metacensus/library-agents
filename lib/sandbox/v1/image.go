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

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

const (
	// imageBudget is the base64 bytes of images one context holds; the
	// sidecar scales an image to fit what the caller's context has left of it,
	// so no result passes Temporal's payload limit.
	imageBudget = 491520

	// minBudgetEdge is the shortest long edge, in pixels, an image is scaled to
	// for the budget; one that fits only below it is refused.
	minBudgetEdge = 512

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

// status is the line an image result's output holds, prefixed by lead and
// closed by tail.
func (s sized) status(lead, tail string) string {
	size := fmt.Sprintf("%dx%d", s.width, s.height)
	if s.scaled() {
		size += fmt.Sprintf(", scaled from %dx%d", s.fromWidth, s.fromHeight)
	}
	return fmt.Sprintf("[%simage %s %s, %d bytes%s]", lead, s.mediaType, size, len(s.data), tail)
}

func (s sized) image() *pb.Image {
	return &pb.Image{MediaType: s.mediaType, Width: uint32(s.width), Height: uint32(s.height), Data: s.data}
}

// tooManyPixels is the error of an image declaring more than maxImagePixels.
type tooManyPixels struct{ w, h int }

func (e tooManyPixels) Error() string {
	return fmt.Sprintf("it is %dx%d pixels, over the %d an image read takes", e.w, e.h, maxImagePixels)
}

// overBudget is the error of an image that fits budget at no long edge of
// edge pixels or more: minBudgetEdge, or its own where that is shorter.
type overBudget struct{ budget, edge int }

func (e overBudget) Error() string {
	return fmt.Sprintf("it fits the %d base64 bytes of images this context has left at no size with a long edge of %d pixels or more", e.budget, e.edge)
}

// budgetLeft is the base64 bytes an image read may return: left, the caller's
// ReadInput.imageBudgetLeft, or imageBudget where left is zero or past it.
func budgetLeft(left uint32) int {
	if left == 0 || left > imageBudget {
		return imageBudget
	}
	return int(left)
}

// size scales data, an image of mediaType, to limits and to budget, in base64
// bytes: within both it keeps its bytes and format; over either it is
// resampled and re-encoded as PNG, at the largest size whose base64 fits the
// budget, its long edge no shorter than minBudgetEdge or its own.
func size(mediaType string, data []byte, limits *pb.ImageLimits, budget int) (sized, error) {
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
	if !out.scaled() && base64Len(len(data)) <= budget {
		return out, nil
	}
	out.mediaType = "image/png"
	if out.data, err = scalePNG(src, w, h); err != nil {
		return sized{}, err
	}
	if base64Len(len(out.data)) <= budget {
		return out, nil
	}
	// The PNG's bytes grow with the long edge, so the largest edge that fits is
	// found by bisection, keeping the aspect; lo starts just under the floor,
	// untried, and stays there if no edge from the floor up fits.
	long := max(w, h)
	edged := func(edge int) (int, int) {
		return max(w*edge/long, 1), max(h*edge/long, 1)
	}
	var best []byte
	floor := min(minBudgetEdge, long)
	lo, hi := floor-1, long
	for hi-lo > 1 {
		mid := (lo + hi) / 2
		sw, sh := edged(mid)
		data, err := scalePNG(src, sw, sh)
		if err != nil {
			return sized{}, err
		}
		if base64Len(len(data)) <= budget {
			lo, best = mid, data
		} else {
			hi = mid
		}
	}
	if best == nil {
		return sized{}, overBudget{budget, floor}
	}
	out.width, out.height = edged(lo)
	out.data = best
	return out, nil
}

// scalePNG resamples src to w x h and encodes it as PNG.
func scalePNG(src image.Image, w, h int) ([]byte, error) {
	dst := image.NewNRGBA(image.Rect(0, 0, w, h))
	draw.CatmullRom.Scale(dst, dst.Bounds(), src, src.Bounds(), draw.Src, nil)
	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// base64Len is the base64 length of n bytes.
func base64Len(n int) int { return 4 * ceilDiv(n, 3) }

// readImage reads the image of size bytes at abs in ranges under execd's
// buffer, and returns it scaled to limits and to budget.
func (a *Activities) readImage(ctx context.Context, abs, mediaType string, total int, limits *pb.ImageLimits, budget int) (*pb.ReadResult, error) {
	if total > maxImageFile {
		return nil, refuse("CODE_FAILED_PRECONDITION", "%s is %d bytes, over the %d an image read takes; inspect it with run", abs, total, maxImageFile)
	}
	var buf bytes.Buffer
	buf.Grow(total)
	if err := a.chunks(ctx, "read", abs, int64(total), &buf); err != nil {
		return nil, err
	}
	s, err := sizeFetched(abs, mediaType, buf.Bytes(), limits, budget)
	if err != nil {
		return nil, err
	}
	return &pb.ReadResult{Output: s.status("", ""), Path: abs, Kind: pb.ReadKind_READ_KIND_IMAGE, Image: s.image()}, nil
}

// sizeFetched is size, its failures refusals naming abs.
func sizeFetched(abs, mediaType string, data []byte, limits *pb.ImageLimits, budget int) (sized, error) {
	s, err := size(mediaType, data, limits, budget)
	var big tooManyPixels
	if errors.As(err, &big) {
		return sized{}, refuse("CODE_FAILED_PRECONDITION", "%s: %v; inspect it with run", abs, err)
	}
	var over overBudget
	if errors.As(err, &over) {
		return sized{}, refuse("CODE_FAILED_PRECONDITION", "%s: %v; read the text with run instead (pdftotext for a PDF)", abs, err)
	}
	if err != nil {
		return sized{}, refuse("CODE_FAILED_PRECONDITION", "%s is not an image that can be decoded (%v); inspect it with run", abs, err)
	}
	return s, nil
}
