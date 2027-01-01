package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"go.temporal.io/sdk/activity"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
)

const (
	// readRange is half execd's 1 MiB buffer, leaving room for the path.
	readRange   = 512 << 10
	diffContext = 3
)

// rangeText refuses all but a readable file, then prints $3 bytes of it from
// byte $2, the first being 1.
const rangeText = readable + `tail -c +"$2" -- "$p" | head -c "$3"`

// unchanged exits 0 if the file at $1 hashes to $2.
const unchanged = `exec 2>/dev/null
[ "$(sha256sum < "$1")" = "$2  -" ]`

// writeUnchanged writes stdin over the file at $1 in place if it hashes to $2.
const writeUnchanged = unchanged + ` || exit 16
cat > "$1" || exit 15`

// written is what Edit heartbeats before it writes: its result, and the hash
// of what it writes.
type written struct {
	Result *pb.EditResult
	Hash   string
}

func (a *Activities) Edit(ctx context.Context, input *pb.EditInput) (*pb.EditResult, error) {
	e, err := newEdit(input.GetArgs())
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	beats := &heartbeats{send: heartbeat}
	if result, err := a.recorded(ctx, beats); result != nil || err != nil {
		return result, err
	}
	if timeout := activity.GetInfo(ctx).HeartbeatTimeout; timeout > 0 {
		go beats.keep(ctx, timeout/3)
	}
	abs, before, err := a.readAll(ctx, input.GetCwd(), input.GetArgs().GetPath())
	if err != nil {
		return nil, err
	}
	result, after, err := e.apply(abs, before)
	if err != nil {
		return nil, err
	}
	if err := a.commit(ctx, beats, result, before, after); err != nil {
		return nil, err
	}
	return result, nil
}

// recorded is the result an earlier attempt recorded, if the file is at the
// hash recorded with it. Its step runs fresh on each attempt, and beats carry
// the record until this attempt makes its own.
func (a *Activities) recorded(ctx context.Context, beats *heartbeats) (*pb.EditResult, error) {
	var w written
	if activity.GetHeartbeatDetails(ctx, &w) != nil {
		return nil, nil
	}
	beats.details = []any{w}
	step := fmt.Sprintf("check/%d", activity.GetInfo(ctx).Attempt)
	_, exit, err := a.Exec(ctx, step, "", nil, "bash", "-c", unchanged, "bash", w.Result.GetPath(), w.Hash)
	if err != nil || exit != 0 {
		return nil, err
	}
	return w.Result, nil
}

func (a *Activities) readAll(ctx context.Context, cwd, path string) (abs string, text []byte, err error) {
	for {
		var chunk []byte
		abs, chunk, err = a.script(ctx, fmt.Sprintf("read/%d", len(text)), cwd, path, nil, rangeText,
			strconv.Itoa(len(text)+1), strconv.Itoa(readRange))
		if err != nil {
			return "", nil, err
		}
		text = append(text, chunk...)
		if len(chunk) < readRange {
			return abs, text, nil
		}
	}
}

func (a *Activities) commit(ctx context.Context, beats *heartbeats, result *pb.EditResult, before, after []byte) error {
	if err := beats.record(ctx, written{Result: result, Hash: hash(after)}); err != nil {
		return err
	}
	_, exit, err := a.Exec(ctx, "write", "", bytes.NewReader(after), "bash", "-c", writeUnchanged, "bash", result.GetPath(), hash(before))
	if err != nil {
		return err
	}
	return exitError("write", exit, result.GetPath())
}

func hash(b []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

type edit struct {
	old, new []byte
	all      bool
}

func newEdit(args *pb.EditArgs) (edit, error) {
	switch {
	case args.GetOld() == "":
		return edit{}, refuse("CODE_INVALID_ARGUMENT", "old is empty; quote the text to replace, or write the whole file")
	case args.GetOld() == args.GetNew():
		return edit{}, refuse("CODE_INVALID_ARGUMENT", "old equals new; put the replacement in new")
	}
	return edit{old: []byte(args.GetOld()), new: []byte(args.GetNew()), all: args.GetAll()}, nil
}

// apply replaces old in text, the file at abs, returning the result and the
// text to write.
func (e edit) apply(abs string, text []byte) (*pb.EditResult, []byte, error) {
	if bytes.IndexByte(text, 0) >= 0 || !utf8.Valid(text) {
		return nil, nil, exitError("edit", 13, abs)
	}
	at := occurrences(text, e.old)
	switch {
	case len(at) == 0:
		if loose := e.loose(text); len(loose) > 0 {
			return nil, nil, refuse("CODE_FAILED_PRECONDITION", "old is not in %s, but is at %s ignoring whitespace; read it and quote old exactly",
				abs, lineList(text, loose))
		}
		return nil, nil, refuse("CODE_FAILED_PRECONDITION", "old is not in %s; read it and quote old exactly", abs)
	case len(at) > 1 && !e.all:
		return nil, nil, refuse("CODE_FAILED_PRECONDITION", "old is in %s %d times, at %s; add context to old to pick one, or set all",
			abs, len(at), lineList(text, at))
	}
	after := bytes.ReplaceAll(text, e.old, e.new)
	full := e.diff(abs, text, after, at)
	diff, cut := bound.WholeLines(full)
	status := []string{fmt.Sprintf("%d replaced", len(at))}
	if cut {
		status = append(status, fmt.Sprintf("diff cut at %d KiB", bound.TextCeiling>>10))
		if line := hiddenLine(full, len(diff)); line > 0 {
			status = append(status, read{}.next(abs, uint64(line)))
		}
	}
	return &pb.EditResult{Output: bound.WithStatus(string(diff), status...), Path: abs, Replaced: uint32(len(at))}, after, nil
}

// occurrences are the offsets of old in text, each found past the last.
func occurrences(text, old []byte) []int {
	var at []int
	for i := 0; ; {
		j := bytes.Index(text[i:], old)
		if j < 0 {
			return at
		}
		at = append(at, i+j)
		i += j + len(old)
	}
}

// loose are the offsets in text where old occurs ignoring whitespace.
func (e edit) loose(text []byte) []int {
	old := withoutSpace(e.old)
	if len(old) == 0 {
		return nil
	}
	at := occurrences(withoutSpace(text), old)
	var loose []int
	for i, kept := 0, 0; i < len(text) && len(loose) < len(at); {
		r, size := utf8.DecodeRune(text[i:])
		if !unicode.IsSpace(r) {
			if kept == at[len(loose)] {
				loose = append(loose, i)
			}
			kept += size
		}
		i += size
	}
	return loose
}

func withoutSpace(b []byte) []byte {
	return bytes.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return -1
		}
		return r
	}, b)
}

// lineList names the lines holding the offsets at, within the text ceiling.
func lineList(text []byte, at []int) string {
	var lines []string
	line, from := 1, 0
	for _, m := range at {
		line += bytes.Count(text[from:m], []byte("\n"))
		from = m
		if n := strconv.Itoa(line); len(lines) == 0 || lines[len(lines)-1] != n {
			lines = append(lines, n)
		}
	}
	if len(lines) == 1 {
		return "line " + lines[0]
	}
	list := strings.Join(lines, ", ")
	if len(list) > bound.TextCeiling {
		list = list[:strings.LastIndex(list[:bound.TextCeiling], ", ")] + ", …"
	}
	return "lines " + list
}

// diff is a unified diff from text to after, which replaces old at each
// offset in at.
func (e edit) diff(abs string, text, after []byte, at []int) []byte {
	changes := e.changes(text, at)
	b := bytes.NewBufferString("--- " + abs + "\n+++ " + abs + "\n")
	line, seen, shift := 1, 0, 0
	for i := 0; i < len(changes); {
		j := i + 1
		for j < len(changes) && bytes.Count(text[changes[j-1].a.to:changes[j].a.from], []byte("\n")) <= 2*diffContext {
			j++
		}
		start := linesBack(text, changes[i].a.from, diffContext)
		line += bytes.Count(text[seen:start], []byte("\n"))
		seen = start
		var hunk bytes.Buffer
		both, minus, plus := 0, 0, 0
		for _, c := range changes[i:j] {
			both += put(&hunk, ' ', text[start:c.a.from])
			minus += put(&hunk, '-', text[c.a.from:c.a.to])
			plus += put(&hunk, '+', after[c.b.from:c.b.to])
			start = c.a.to
		}
		both += put(&hunk, ' ', text[start:linesOn(text, start, diffContext)])
		fmt.Fprintf(b, "@@ -%s +%s @@\n", hunkRange(line, both+minus), hunkRange(line+shift, both+plus))
		b.Write(hunk.Bytes())
		shift += plus - minus
		i = j
	}
	return b.Bytes()
}

// hiddenLine is the first line of the new side that diff shows from byte kept
// on, or 0 if none.
func hiddenLine(diff []byte, kept int) int {
	line, skip := 0, 0
	for i := linesOn(diff, 0, 2); i < len(diff); i = linesOn(diff, i, 1) {
		switch diff[i] {
		case '@':
			_, _ = fmt.Sscanf(string(diff[i:linesOn(diff, i, 1)]), "@@ -%d,%d +%d,", &skip, &skip, &line) //nolint:errcheck // a header that does not parse leaves line where the last one put it
		case ' ', '+':
			if i >= kept {
				return line
			}
			line++
		}
	}
	return 0
}

// change is a run of whole lines in text, and the run after holds in their place.
type change struct{ a, b span }

type span struct{ from, to int }

// changes are the runs of whole lines the replacements at each offset in at
// touch, with the line after where one ends its run mid-line; runs that share
// or abut a line are one.
func (e edit) changes(text []byte, at []int) []change {
	shift := len(e.new) - len(e.old)
	var changes []change
	for k, m := range at {
		from, to := bytes.LastIndexByte(text[:m], '\n')+1, linesOn(text, m+len(e.old)-1, 1)
		if bytes.HasSuffix(e.old, []byte("\n")) && !bytes.HasSuffix(e.new, []byte("\n")) && (len(e.new) > 0 || from < m) {
			to = linesOn(text, to, 1)
		}
		if n := len(changes); n > 0 && from <= changes[n-1].a.to {
			changes[n-1].a.to, changes[n-1].b.to = to, to+(k+1)*shift
			continue
		}
		changes = append(changes, change{a: span{from, to}, b: span{from + k*shift, to + (k+1)*shift}})
	}
	return changes
}

// linesBack is the start of the nth line before the line starting at i.
func linesBack(text []byte, i, n int) int {
	for ; n > 0 && i > 0; n-- {
		i = bytes.LastIndexByte(text[:i-1], '\n') + 1
	}
	return i
}

// linesOn is the end of the nth line on from the line holding i.
func linesOn(text []byte, i, n int) int {
	for ; n > 0 && i < len(text); n-- {
		if j := bytes.IndexByte(text[i:], '\n'); j >= 0 {
			i += j + 1
		} else {
			i = len(text)
		}
	}
	return i
}

// put writes each line of s to b after mark, and returns how many.
func put(b *bytes.Buffer, mark byte, s []byte) int {
	n := 0
	for ; len(s) > 0; n++ {
		line, rest, ended := bytes.Cut(s, []byte("\n"))
		b.WriteByte(mark)
		b.Write(line)
		b.WriteByte('\n')
		if !ended {
			b.WriteString("\\ No newline at end of file\n")
		}
		s = rest
	}
	return n
}

// hunkRange is a hunk's start and length on one side; an empty side starts at
// the line before.
func hunkRange(start, n int) string {
	if n == 0 {
		start--
	}
	return fmt.Sprintf("%d,%d", start, n)
}

// heartbeats sends an attempt's heartbeats, at each record and every beat
// between, each carrying the last record.
type heartbeats struct {
	mu      sync.Mutex
	send    func(ctx context.Context, details ...any) error
	details []any
}

func (h *heartbeats) record(ctx context.Context, details ...any) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.details = details
	return h.send(ctx, details...)
}

func (h *heartbeats) keep(ctx context.Context, beat time.Duration) {
	tick := time.NewTicker(beat)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			h.mu.Lock()
			_ = h.send(ctx, h.details...) //nolint:errcheck // a beat lost is resent on the next tick
			h.mu.Unlock()
		}
	}
}

// heartbeat sends details as the attempt's heartbeat when called, failing if
// the server does not take them; activity.RecordHeartbeat holds back a call
// made within 0.8 × the heartbeat timeout of the last it sent.
func heartbeat(ctx context.Context, details ...any) error {
	return activity.GetClient(ctx).RecordActivityHeartbeat(ctx, activity.GetInfo(ctx).TaskToken, details...)
}
