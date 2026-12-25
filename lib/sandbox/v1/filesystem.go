package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/types/known/durationpb"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

const (
	// stdinWrite keeps each write under execd's 4 MiB request.
	stdinWrite = 1 << 20
	// closeWait bounds closing a stdin whose source failed.
	closeWait = 10 * time.Second
)

// resolved starts every Filesystem script: stderr dropped, and $p the path in
// $1 made absolute against the cwd, printed as the output's first field.
const resolved = `exec 2>/dev/null
p=$(realpath -ms -- "${1:-.}")
printf '%s\0' "$p"
`

// readable refuses all but a readable regular file at $p.
const readable = `[ -e "$p" ] || exit 10
[ -d "$p" ] && exit 11
[ -r "$p" ] || exit 12
[ -f "$p" ] || exit 13
`

// refusals are the exits a script refuses its call by, each message
// formatted with the path.
var refusals = map[int32]struct{ code, format string }{
	10: {"CODE_NOT_FOUND", "%s does not exist; list or search for it"},
	11: {"CODE_FAILED_PRECONDITION", "%s is a directory; list it"},
	12: {"CODE_FAILED_PRECONDITION", "%s is unreadable; check its permissions with run"},
	13: {"CODE_FAILED_PRECONDITION", "%s is not text; inspect it with run"},
	14: {"CODE_INVALID_ARGUMENT", "the pattern is not valid PCRE, so %s was not searched; fix it, or set literal"},
	15: {"CODE_FAILED_PRECONDITION", "%s cannot be written; check it and its parents with run"},
	16: {"CODE_FAILED_PRECONDITION", "%s changed since edit read it; edit it again"},
	17: {"CODE_FAILED_PRECONDITION", "%s is not a regular file"},
	18: {"CODE_FAILED_PRECONDITION", "%s arrived at another size or sha256 than named, so it was not written"},
}

// pruned are the directories list and search never enter below their path.
var pruned = []string{".git", "node_modules", ".venv", "__pycache__"}

// script runs body after resolved, as exec does, its args from $2, and
// returns path made absolute and what body printed.
func (a *Activities) script(ctx context.Context, step, cwd, path string, stdin io.Reader, body string, args ...string) (string, []byte, error) {
	out, exit, err := a.stream(ctx, step, cwd, stdin, append([]string{"bash", "-c", resolved + body, "bash", path}, args...)...)
	if err != nil {
		return "", nil, err
	}
	abs, out := field(out)
	if err := exitError(step, exit, abs); err != nil {
		return "", nil, err
	}
	return abs, out, nil
}

func exitError(step string, exit int32, path string) error {
	if exit == 0 {
		return nil
	}
	if r, ok := refusals[exit]; ok {
		return refuse(r.code, r.format, path)
	}
	return internal("%s exited %d", step, exit)
}

// Exec runs argv once in the sandbox, in cwd, writing it stdin unless nil, and
// returns its output and exit code. It spawns with no holder, keyed so that a
// retry of the calling activity finds the process its first attempt spawned
// at step. execd's refusals fail the activity unretried.
func (a *Activities) Exec(ctx context.Context, step, cwd string, stdin []byte, argv ...string) ([]byte, int32, error) {
	var r io.Reader
	if stdin != nil {
		r = bytes.NewReader(stdin)
	}
	return a.stream(ctx, step, cwd, r, argv...)
}

// stream is Exec, its stdin read from r unless nil.
func (a *Activities) stream(ctx context.Context, step, cwd string, stdin io.Reader, argv ...string) (_ []byte, _ int32, err error) {
	defer func() { err = refusal(err) }()
	info := activity.GetInfo(ctx)
	client := execd.Client(a.address)
	spawn := &execdv1.SpawnRequest{Key: key(info) + "/" + step, Argv: argv, Cwd: cwd, Env: map[string]string{"LC_ALL": "C.UTF-8"}}
	if stdin != nil {
		spawn.Stdin = execdv1.Stdin_STDIN_PIPE
	}
	spawned, err := client.Spawn(ctx, spawn)
	if err != nil {
		return nil, 0, err
	}
	process := spawned.GetProcess()
	if err := feed(ctx, client, process, stdin); err != nil {
		return nil, 0, err
	}
	var out []byte
	for {
		read, err := client.Read(ctx, &execdv1.ReadRequest{Process: process, Cursor: int64(len(out)), Wait: durationpb.New(time.Until(info.Deadline))})
		switch {
		case err != nil:
			return nil, 0, err
		case read.GetDropped():
			return nil, 0, internal("%s's output passed execd's buffer", step)
		}
		out = append(out, read.GetBytes()...)
		switch state := read.GetState(); {
		case state.GetStatus() == execdv1.Status_STATUS_RUNNING || read.GetCursor() < read.GetEnd():
			continue
		case state.GetStatus() == execdv1.Status_STATUS_EXITED:
			return out, state.GetExit(), nil
		case state.GetStatus() == execdv1.Status_STATUS_SIGNALED:
			return nil, 0, internal("%s was signaled %s", step, state.GetSignal())
		case state.GetStatus() == execdv1.Status_STATUS_FAULTED:
			return nil, 0, internal("execd could not observe %s's end or output", step)
		default:
			return nil, 0, fmt.Errorf("execd lost %s's process %s", step, process)
		}
	}
}

// feed writes stdin to process, closing it with the last write. A process
// that ends first has read what it wanted. A failure closes stdin too, past
// the activity's end, so the process ends rather than waits.
func feed(ctx context.Context, client execd.Client, process string, stdin io.Reader) (err error) {
	if stdin == nil {
		return nil
	}
	defer func() {
		if err != nil {
			closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeWait)
			defer cancel()
			_, _ = client.Write(closing, &execdv1.WriteRequest{Process: process, Eof: true}) //nolint:errcheck // the activity has failed already; a process that ended needs no close
		}
	}()
	buf := make([]byte, stdinWrite)
	for i := 0; ; i++ {
		n, err := io.ReadFull(stdin, buf)
		last := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !last {
			return err
		}
		_, err = client.Write(ctx, &execdv1.WriteRequest{Process: process, Key: strconv.Itoa(i), Bytes: buf[:n], Eof: last})
		switch {
		case errors.As(err, new(*execd.Error)), err == nil && last:
			return nil
		case err != nil:
			return err
		}
	}
}

func field(b []byte) (string, []byte) {
	f, rest, _ := bytes.Cut(b, []byte{0})
	return string(f), rest
}

func plural(n uint64, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

func refuse(code, format string, args ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, args...), code, nil)
}

// internal fails a call unretried, a retry finding the same ended process.
func internal(format string, args ...any) error {
	return refuse("CODE_INTERNAL", format+"; call again", args...)
}
