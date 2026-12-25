package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// getChunk is half execd's 1 MiB output buffer, so no read of a chunk drops.
const getChunk = 512 << 10

// sizeFile refuses all but a readable regular file at $p, and prints its size.
const sizeFile = `[ -e "$p" ] || exit 10
[ -d "$p" ] && exit 11
[ -r "$p" ] || exit 12
[ -f "$p" ] || exit 17
printf '%s' "$(($(wc -c < "$p")))"`

// chunk prints $3 bytes of file $1 from byte $2, counted from 1.
const chunk = `exec 2>/dev/null; tail -c "+$2" -- "$1" | head -c "$3"`

// RegisterFileActivities registers PutFile, GetFile, Fetch and Deposit, which
// a Handle reaches.
func RegisterFileActivities(w worker.Worker, activities *Activities) {
	pb.RegisterFileTransfersActivities(w, activities)
}

func (a *Activities) PutFile(ctx context.Context, input *pb.PutFileInput) (*pb.PutFileResult, error) {
	if err := handle.TooLarge(input.GetPath(), len(input.GetData())); err != nil {
		return nil, err
	}
	abs, _, err := a.script(ctx, "put", "", input.GetPath(), bytes.NewReader(input.GetData()), writeFile)
	if err != nil {
		return nil, err
	}
	return &pb.PutFileResult{Path: abs}, nil
}

// GetFile reads in chunks, each its own process, as execd's buffer holds less
// than a whole file and its path.
func (a *Activities) GetFile(ctx context.Context, input *pb.GetFileInput) (*pb.GetFileResult, error) {
	abs, out, err := a.script(ctx, "get", "", input.GetPath(), nil, sizeFile)
	if err != nil {
		return nil, err
	}
	size, err := strconv.Atoi(string(out))
	if err != nil {
		return nil, internal("get sized %s at %q", abs, out)
	}
	if err := handle.TooLarge(abs, size); err != nil {
		return nil, err
	}
	data := make([]byte, 0, size)
	for from := 0; from < size; from += getChunk {
		step := "get/" + strconv.Itoa(from)
		part, exit, err := a.Exec(ctx, step, "", nil, "bash", "-c", chunk, "bash", abs, strconv.Itoa(from+1), strconv.Itoa(getChunk))
		if err != nil {
			return nil, err
		}
		if err := exitError(step, exit, abs); err != nil {
			return nil, err
		}
		data = append(data, part...)
	}
	if len(data) != size {
		return nil, internal("%s changed while get read it", abs)
	}
	return &pb.GetFileResult{Path: abs, Data: data}, nil
}

// fetchFile writes stdin to a file beside $p, and renames it over $p only if
// its size is $2 and its sha256 $3.
const fetchFile = `[ -d "$p" ] && exit 11
mkdir -p -- "$(dirname -- "$p")" && t=$(mktemp -- "$p.fetch.XXXXXX") || exit 15
trap 'rm -f -- "$t"' EXIT
cat > "$t" || exit 15
d=$(sha256sum < "$t")
[ "$(($(wc -c < "$t")))" = "$2" ] && [ "${d%% *}" = "$3" ] || exit 18
mv -fT -- "$t" "$p" || exit 15`

// digest is a sha256 as Fetch takes it.
var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (a *Activities) Fetch(ctx context.Context, input *pb.FetchInput) (*pb.FetchResult, error) {
	if err := checkFetch(input); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, input.GetUrl(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, unURL(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if err := answered(resp, "fetch "+input.GetPath()); err != nil {
		return nil, err
	}
	// One byte past size, so an object that runs over arrives at another size.
	body := &beating{ctx: ctx, r: io.LimitReader(resp.Body, int64(input.GetSize())+1)}
	step := fmt.Sprintf("fetch/%d", activity.GetInfo(ctx).Attempt)
	abs, _, err := a.script(ctx, step, "", input.GetPath(), body, fetchFile, strconv.FormatUint(input.GetSize(), 10), input.GetSha256())
	if err != nil {
		return nil, err
	}
	return &pb.FetchResult{Path: abs}, nil
}

func checkFetch(input *pb.FetchInput) error {
	if !digest.MatchString(input.GetSha256()) {
		return refuse("CODE_INVALID_ARGUMENT", "sha256 %q is not 64 lowercase hex digits", input.GetSha256())
	}
	return checkURL(input.GetUrl())
}

// Deposit reads in chunks, as GetFile does, each attempt in processes of its
// own, and streams them to the store as they come.
func (a *Activities) Deposit(ctx context.Context, input *pb.DepositInput) (*pb.DepositResult, error) {
	if err := checkDeposit(input); err != nil {
		return nil, err
	}
	step := fmt.Sprintf("deposit/%d", activity.GetInfo(ctx).Attempt)
	abs, out, err := a.script(ctx, step, "", input.GetPath(), nil, sizeFile)
	if err != nil {
		return nil, err
	}
	size, err := strconv.ParseInt(string(out), 10, 64)
	if err != nil {
		return nil, internal("deposit sized %s at %q", abs, out)
	}
	sum := sha256.New()
	body, write := io.Pipe()
	read := make(chan error, 1)
	go func() {
		err := a.chunks(ctx, step, abs, size, io.MultiWriter(write, sum))
		_ = write.CloseWithError(err)
		read <- err
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, input.GetUrl(), body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = size
	if size == 0 {
		// A zero ContentLength on a body is unknown, and a store refuses a PUT without one.
		req.Body = http.NoBody
	}
	resp, err := http.DefaultClient.Do(req)
	_ = body.CloseWithError(io.ErrClosedPipe)
	// A chunk's own failure, not the PUT's wrapping of it, keeps its refusal.
	if chunkErr := <-read; chunkErr != nil && !errors.Is(chunkErr, io.ErrClosedPipe) {
		return nil, chunkErr
	}
	if err != nil {
		return nil, unURL(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if err := answered(resp, "deposit "+abs); err != nil {
		return nil, err
	}
	return &pb.DepositResult{Key: input.GetKey(), Sha256: hex.EncodeToString(sum.Sum(nil)), Size: uint64(size)}, nil
}

func checkDeposit(input *pb.DepositInput) error {
	if input.GetKey() == "" {
		return refuse("CODE_INVALID_ARGUMENT", "a deposit names the key its url writes")
	}
	return checkURL(input.GetUrl())
}

// chunks writes size bytes of abs to w, a process per getChunk, heartbeating
// each.
func (a *Activities) chunks(ctx context.Context, step, abs string, size int64, w io.Writer) error {
	var moved int64
	for moved < size {
		part, exit, err := a.Exec(ctx, step+"/"+strconv.FormatInt(moved, 10), "", nil, "bash", "-c", chunk, "bash", abs, strconv.FormatInt(moved+1, 10), strconv.Itoa(getChunk))
		if err != nil {
			return err
		}
		if err := exitError(step, exit, abs); err != nil {
			return err
		}
		if len(part) == 0 {
			return internal("%s changed while deposit read it", abs)
		}
		if _, err := w.Write(part); err != nil {
			return err
		}
		moved += int64(len(part))
		activity.RecordHeartbeat(ctx, moved)
	}
	if moved != size {
		return internal("%s changed while deposit read it", abs)
	}
	return nil
}

func checkURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return refuse("CODE_INVALID_ARGUMENT", "the url is not an http or https URL a Grant mints")
	}
	return nil
}

// unURL drops the URL, and the signature in its query, from a request's error.
func unURL(err error) error {
	var u *url.Error
	if errors.As(err, &u) {
		return fmt.Errorf("%s: %w", u.Op, u.Err)
	}
	return err
}

// answered refuses a store's 4xx unretried, as it answers a URL past its
// 5 minutes, and fails on a 5xx for a retry.
func answered(resp *http.Response, what string) error {
	switch {
	case resp.StatusCode < 300:
		return nil
	case resp.StatusCode < 500:
		return refuse("CODE_FAILED_PRECONDITION", "the store answered %s to %s; grant a new URL", resp.Status, what)
	default:
		return fmt.Errorf("the store answered %s to %s", resp.Status, what)
	}
}

// beating heartbeats the bytes read through it.
type beating struct {
	ctx context.Context
	r   io.Reader
	n   int64
}

func (b *beating) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.n += int64(n)
	activity.RecordHeartbeat(b.ctx, b.n)
	return n, err
}
