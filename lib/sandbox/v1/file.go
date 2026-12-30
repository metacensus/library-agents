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
	"strings"
	"time"

	"github.com/metacensus/library-api/go/kit"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// transferClient is Fetch's and Deposit's client, bounded by their
// start_to_close (proto/sandbox/v1/filesystem.proto).
var transferClient = kit.NewClient(10 * time.Minute)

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
	var data bytes.Buffer
	data.Grow(size)
	if err := a.chunks(ctx, "get", abs, int64(size), &data); err != nil {
		return nil, err
	}
	return &pb.GetFileResult{Path: abs, Data: data.Bytes()}, nil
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
	info := activity.GetInfo(ctx)
	// Each earlier attempt is closed, as one may have failed before it closed
	// those before it.
	var open error
	for earlier := int32(1); earlier < info.Attempt; earlier++ {
		if err := a.abandon(ctx, fmt.Sprintf("%s/fetch/%d", key(info), earlier)); err != nil {
			open = errors.Join(open, fmt.Errorf("cannot close attempt %d: %w", earlier, err))
		}
	}
	if open != nil {
		return nil, fmt.Errorf("fetch %s: %w", input.GetPath(), open)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, input.GetUrl(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := transferClient.Do(req)
	if err != nil {
		return nil, unURL(err)
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // the body is read or abandoned; nothing it holds is lost
	if err := answered(resp, "fetch "+input.GetPath()); err != nil {
		return nil, err
	}
	// One byte past size, so an object that runs over arrives at another size.
	body := &beating{ctx: ctx, r: io.LimitReader(resp.Body, int64(input.GetSize())+1)}
	abs, _, err := a.script(ctx, fmt.Sprintf("fetch/%d", info.Attempt), "", input.GetPath(), body, fetchFile, strconv.FormatUint(input.GetSize(), 10), input.GetSha256())
	// A stream cut short fails for a retry, not as the mismatch its short file
	// reads as: the body's error wins over the script's on purpose.
	if body.err != nil {
		return nil, fmt.Errorf("fetch %s: %w", input.GetPath(), unURL(body.err))
	}
	if err != nil {
		return nil, err
	}
	return &pb.FetchResult{Path: abs}, nil
}

// abandon closes the stdin of the process spawned at key, an earlier attempt's
// fetch, so it ends and removes its partial file. Where none was spawned, it
// spawns true there, which ends at once. execd refuses the close of a process
// that has ended, or has no stdin, as a failed precondition: it needs none.
func (a *Activities) abandon(ctx context.Context, key string) error {
	client := execd.Client(a.address)
	spawned, err := client.Spawn(ctx, &execdv1.SpawnRequest{Key: key, Argv: []string{"true"}})
	if err != nil {
		return err
	}
	_, err = client.Write(ctx, &execdv1.WriteRequest{Process: spawned.GetProcess(), Eof: true})
	var refused *execd.Error
	if errors.As(err, &refused) && refused.Code == execdv1.Code_CODE_FAILED_PRECONDITION {
		return nil
	}
	return err
}

func checkFetch(input *pb.FetchInput) error {
	if !digest.MatchString(input.GetSha256()) {
		return refuse("CODE_INVALID_ARGUMENT", "sha256 %q is not 64 lowercase hex digits", input.GetSha256())
	}
	_, err := checkURL(input.GetUrl())
	return err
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
	resp, err := transferClient.Do(req)
	_ = body.CloseWithError(io.ErrClosedPipe)
	// A chunk's own failure, not the PUT's wrapping of it, keeps its refusal.
	if chunkErr := <-read; chunkErr != nil && !errors.Is(chunkErr, io.ErrClosedPipe) {
		return nil, chunkErr
	}
	if err != nil {
		return nil, unURL(err)
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // the body is read or abandoned; nothing it holds is lost
	if err := answered(resp, "deposit "+abs); err != nil {
		return nil, err
	}
	return &pb.DepositResult{Key: input.GetKey(), Sha256: hex.EncodeToString(sum.Sum(nil)), Size: uint64(size)}, nil
}

func checkDeposit(input *pb.DepositInput) error {
	if input.GetKey() == "" {
		return refuse("CODE_INVALID_ARGUMENT", "a deposit names the key its url writes")
	}
	u, err := checkURL(input.GetUrl())
	if err != nil {
		return err
	}
	if !strings.HasSuffix(u.Path, "/"+input.GetKey()) {
		return refuse("CODE_INVALID_ARGUMENT", "the url writes %s, not key %q", u.Path, input.GetKey())
	}
	return nil
}

// chunks writes the size bytes of abs to w in chunks, each its own process
// at step/<offset>, as execd's buffer holds less than a whole file,
// heartbeating each. A file of another size changed while the activity named
// by step's head read it.
func (a *Activities) chunks(ctx context.Context, step, abs string, size int64, w io.Writer) error {
	var moved int64
	for from := int64(0); from < size; from += getChunk {
		name := step + "/" + strconv.FormatInt(from, 10)
		part, exit, err := a.Exec(ctx, name, "", nil, "bash", "-c", chunk, "bash", abs, strconv.FormatInt(from+1, 10), strconv.Itoa(getChunk))
		if err != nil {
			return err
		}
		if err := exitError(name, exit, abs); err != nil {
			return err
		}
		if _, err := w.Write(part); err != nil {
			return err
		}
		moved += int64(len(part))
		activity.RecordHeartbeat(ctx, moved)
	}
	if moved != size {
		who, _, _ := strings.Cut(step, "/")
		return internal("%s changed while %s read it", abs, who)
	}
	return nil
}

func checkURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, refuse("CODE_INVALID_ARGUMENT", "the url is not an http or https URL a Grant mints")
	}
	return u, nil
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
		return refuse("CODE_FAILED_PRECONDITION", "the store answered %s to %s; %s", resp.Status, what, handle.URLExpired)
	default:
		return fmt.Errorf("the store answered %s to %s", resp.Status, what)
	}
}

// beating heartbeats the bytes read through it, and keeps any error but the
// end.
type beating struct {
	ctx context.Context
	r   io.Reader
	n   int64
	err error
}

func (b *beating) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.n += int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	activity.RecordHeartbeat(b.ctx, b.n)
	return n, err
}
