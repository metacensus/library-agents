package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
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
// start_to_close (proto/sandbox/v1/filesystem.proto). It follows no redirect,
// so a URL reaches only the store that granted it.
var transferClient = func() *http.Client {
	c := kit.NewClient(10 * time.Minute)
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return c
}()

// getChunk is half execd's 1 MiB output buffer, so no read of a chunk drops.
const getChunk = 512 << 10

// sizeFile refuses all but a readable regular file at $p, and prints its size.
const sizeFile = `[ -e "$p" ] || exit 10
[ -d "$p" ] && exit 11
[ -r "$p" ] || exit 12
[ -f "$p" ] || exit 17
printf '%s' "$(($(wc -c < "$p")))"`

// window prints the next $3 bytes of file $1 for each line stdin sends, and
// exits once it has printed all $2; it exits 19 once the file is not $2 bytes,
// and ends when a minute passes with no line, as one whose reader died does.
const window = `exec 2>/dev/null
for ((from = 1; ; from += $3)); do
	[ "$(($(wc -c < "$1")))" = "$2" ] || exit 19
	((from <= $2)) || exit 0
	read -r -t 60 || exit
	tail -c "+$from" -- "$1" | head -c "$3"
done`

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

// Deposit sizes the file afresh on each attempt, reads it as GetFile does, and
// streams it to the store as it comes.
func (a *Activities) Deposit(ctx context.Context, input *pb.DepositInput) (*pb.DepositResult, error) {
	if err := checkDeposit(input); err != nil {
		return nil, err
	}
	abs, out, err := a.script(ctx, fmt.Sprintf("deposit/%d", activity.GetInfo(ctx).Attempt), "", input.GetPath(), nil, sizeFile)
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
		err := a.chunks(ctx, "deposit", abs, size, io.MultiWriter(write, sum))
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

// chunks writes the size bytes of abs to w, heartbeating each chunk, from one
// process per attempt at step/read/<attempt>, which prints a chunk each time
// it is asked: execd's buffer holds less than a whole file, so the process
// never runs a chunk ahead of what was read.
func (a *Activities) chunks(ctx context.Context, step, abs string, size int64, w io.Writer) (err error) {
	defer func() { err = refusal(err) }()
	client := execd.Client(a.address)
	step = fmt.Sprintf("%s/read/%d", step, activity.GetInfo(ctx).Attempt)
	process, err := launch(ctx, client, step, "", true, "bash", "-c", window, "bash", abs, strconv.FormatInt(size, 10), strconv.Itoa(getChunk))
	if err != nil {
		return err
	}
	for from, cursor := int64(0), int64(0); ; from += getChunk {
		// A process that has ended refuses the ask; the read finds its exit.
		if _, err := client.Write(ctx, &execdv1.WriteRequest{Process: process, Bytes: []byte("\n")}); err != nil && !errors.As(err, new(*execd.Error)) {
			return err
		}
		until := from + getChunk
		if until >= size {
			until = math.MaxInt64 // the last chunk, read to the process's end
		}
		var exit int32
		var ended bool
		if cursor, exit, ended, err = copyOutput(ctx, client, step, process, cursor, until, w); err != nil {
			return err
		}
		if ended {
			return exitError(step, exit, abs)
		}
		activity.RecordHeartbeat(ctx, cursor)
	}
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

// answered fails on a store's 429 or 5xx for a retry, and refuses a redirect
// unretried, as it does any other 4xx, a URL past grant.Expiry's among them.
func answered(resp *http.Response, what string) error {
	switch {
	case resp.StatusCode < 300:
		return nil
	case resp.StatusCode < 400:
		return refuse("CODE_FAILED_PRECONDITION", "the store answered %s to %s, a redirect, which a transfer never follows", resp.Status, what)
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		return fmt.Errorf("the store answered %s to %s", resp.Status, what)
	default:
		return refuse("CODE_FAILED_PRECONDITION", "the store answered %s to %s; grant a new URL", resp.Status, what)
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
