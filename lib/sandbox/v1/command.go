package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"go.temporal.io/sdk/activity"
	"google.golang.org/protobuf/types/known/durationpb"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

const (
	defaultWait = 30 * time.Second
	replyMargin = 10 * time.Second
	maxTimeout  = time.Hour
	// headSize and tailSize bound what a result carries into history.
	headSize = 8 << 10
	tailSize = 24 << 10
	maxLabel = 1 << 10

	killGrace  = 5 * time.Second
	maxCommand = 80
	// settle spaces reads once only a process's end counts, not each write.
	settle = 250 * time.Millisecond
)

const wrapper = `trap '[ -f /dev/stdout ] || printf "\0agents:cwd=%s\0" "$PWD"' EXIT
eval "$1"`

var epilogue = []byte("\x00agents:cwd=")

func (a *Activities) Run(ctx context.Context, input *pb.RunInput) (_ *pb.RunResult, err error) {
	defer func() { err = refusal(err) }()
	info := activity.GetInfo(ctx)
	r := newRun(info, input)
	client := execd.Client(a.address)
	var process string
	if activity.GetHeartbeatDetails(ctx, &process) != nil {
		spawned, err := client.Spawn(ctx, r.spawn)
		if err != nil {
			return nil, err
		}
		process = spawned.GetProcess()
	}
	c, err := follow(ctx, client, process, 0, info.StartedTime.Add(r.wait))
	if err != nil {
		return nil, err
	}
	held, err := client.Info(ctx, &execdv1.InfoRequest{Process: process})
	if err != nil {
		return nil, err
	}
	final, found := c.cutEpilogue()
	persisted, cwdPart := commit(input, c.state, final, found)
	return &pb.RunResult{
		Process:   process,
		State:     c.state,
		Output:    c.text(statusLine(held, c, time.Now(), cwdPart)),
		Cursor:    c.cursor,
		Truncated: c.elided > 0,
		Cwd:       persisted,
	}, nil
}

type run struct {
	spawn *execdv1.SpawnRequest
	wait  time.Duration
}

func newRun(info activity.Info, input *pb.RunInput) run {
	args := input.GetArgs()
	wait := defaultWait
	if args.Wait != nil {
		wait = time.Duration(args.GetWait()) * time.Second
	}
	if args.GetBackground() {
		wait = 0
	}
	timeout := time.Duration(args.GetTimeout()) * time.Second
	if timeout == 0 || timeout > maxTimeout {
		timeout = maxTimeout
	}
	cwd := input.GetCwd()
	switch c := args.GetCwd(); {
	case path.IsAbs(c):
		cwd = c
	case c != "":
		cwd = path.Join(cwd, c)
	}
	label := args.GetCommand()
	if len(label) > maxLabel {
		label = strings.ToValidUTF8(label[:maxLabel], "")
	}
	env, stdin := args.GetEnv(), execdv1.Stdin_STDIN_UNSPECIFIED
	switch {
	case args.GetTty():
		env, stdin = map[string]string{"TERM": "dumb"}, execdv1.Stdin_STDIN_PTY
		maps.Copy(env, args.GetEnv())
	case args.GetInteractive():
		stdin = execdv1.Stdin_STDIN_PIPE
	}
	return run{
		spawn: &execdv1.SpawnRequest{
			Key:     key(info),
			Holder:  info.WorkflowExecution.ID,
			Argv:    []string{"bash", "-c", wrapper, "bash", args.GetCommand()},
			Cwd:     cwd,
			Env:     env,
			Stdin:   stdin,
			Timeout: durationpb.New(timeout),
			Label:   label,
		},
		wait: cutWait(info, wait),
	}
}

func key(info activity.Info) string {
	return info.WorkflowExecution.ID + "/" + info.WorkflowExecution.RunID + "/" + info.ActivityID
}

func cutWait(info activity.Info, wait time.Duration) time.Duration {
	return min(wait, info.Deadline.Sub(info.StartedTime)-replyMargin)
}

// capture is a process's output as a result keeps it: the head, then the tail
// past any elided bytes.
type capture struct {
	head, tail []byte
	// since is the first elided byte execd still holds.
	since, elided int64
	cursor        int64
	state         *execdv1.State
}

func follow(ctx context.Context, client execd.Client, process string, start int64, until time.Time) (*capture, error) {
	c := &capture{cursor: start}
	full := false
	var read *execdv1.ReadReply
	for {
		activity.RecordHeartbeat(ctx, process)
		var err error
		read, err = client.Read(ctx, &execdv1.ReadRequest{
			Process: process,
			Cursor:  c.cursor,
			Max:     uint32(headSize - len(c.head)),
			Wait:    durationpb.New(time.Until(until)),
		})
		if err != nil {
			return nil, err
		}
		if read.GetDropped() {
			full, c.since = true, read.GetCursor()-int64(len(read.GetBytes()))
		}
		if !full {
			c.head = append(c.head, read.GetBytes()...)
			full = len(c.head) == headSize
		}
		c.cursor = read.GetCursor()
		if full {
			c.cursor = read.GetEnd()
		}
		ended := read.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING
		if ended && c.cursor == read.GetEnd() || !time.Now().Before(until) {
			break
		}
		if full {
			time.Sleep(settle)
		}
	}
	c.state = read.GetState()
	headEnd := start + int64(len(c.head))
	c.since = max(c.since, headEnd)
	if from := max(c.since, read.GetEnd()-tailSize); from < read.GetEnd() {
		tail, err := client.Read(ctx, &execdv1.ReadRequest{Process: process, Cursor: from, Max: tailSize})
		if err != nil {
			return nil, err
		}
		c.cursor = tail.GetCursor()
		if tailStart := c.cursor - int64(len(tail.GetBytes())); tailStart > headEnd {
			c.tail, c.elided = tail.GetBytes(), tailStart-headEnd
		} else {
			c.head = append(c.head, tail.GetBytes()...)
		}
	}
	return c, nil
}

func (c *capture) cutEpilogue() (string, bool) {
	for _, out := range []*[]byte{&c.tail, &c.head} {
		i := bytes.LastIndex(*out, epilogue)
		if i < 0 {
			continue
		}
		if cwd, rest, found := bytes.Cut((*out)[i+len(epilogue):], []byte{0}); found {
			*out = append((*out)[:i], rest...)
			return string(cwd), true
		}
	}
	return "", false
}

func (c *capture) text(line string) string {
	out := string(strip(c.head))
	if c.elided > 0 {
		out = endLine(out) + fmt.Sprintf("[%d bytes elided]\n", c.elided)
	}
	return strings.ToValidUTF8(endLine(out+string(strip(c.tail)))+line, "\uFFFD")
}

// Elide keeps text's head and tail as a command's result does, marking the
// bytes between.
func Elide(text string) string {
	n := len(text) - textCeiling
	if n <= 0 {
		return text
	}
	c := &capture{head: []byte(text[:headSize]), tail: []byte(text[len(text)-tailSize:]), elided: int64(n)}
	return c.text("")
}

// strip removes b's 7-bit ECMA-48 escapes, dropping one cut by b's end.
func strip(b []byte) []byte {
	var out []byte
	for {
		i := bytes.IndexByte(b, '\x1b')
		if i < 0 {
			return append(out, b...)
		}
		out = append(out, b[:i]...)
		b = b[i+escape(b[i:]):]
	}
}

// escape is the length of the escape b starts with.
func escape(b []byte) int {
	if len(b) < 2 {
		return len(b)
	}
	switch b[1] {
	case '[':
		return 2 + sequence(b[2:], 0x3f)
	case ']', 'P', 'X', '^', '_':
		for i := 2; i < len(b); i++ {
			switch b[i] {
			case '\a':
				return i + 1
			case '\x1b': // ST, or another escape
				return i
			case '\n':
				return 2
			}
		}
		return len(b)
	}
	return 1 + sequence(b[1:], 0x2f)
}

func sequence(b []byte, last byte) int {
	i := 0
	for i < len(b) && b[i] >= 0x20 && b[i] <= last {
		i++
	}
	if i < len(b) && b[i] > last && b[i] <= 0x7e {
		i++
	}
	return i
}

func endLine(s string) string {
	if s == "" || strings.HasSuffix(s, "\n") {
		return s
	}
	return s + "\n"
}

func commit(input *pb.RunInput, state *execdv1.State, final string, found bool) (persisted, cwdPart string) {
	switch {
	case input.GetArgs().GetCwd() != "":
		return input.GetCwd(), "cwd unchanged: cwd given"
	case state.GetStatus() != execdv1.Status_STATUS_EXITED:
		return input.GetCwd(), "cwd unchanged: " + spec(state.GetStatus())
	case !found:
		return input.GetCwd(), "cwd unchanged: no epilogue"
	case !utf8.ValidString(final):
		return input.GetCwd(), "cwd unchanged: cwd not UTF-8"
	}
	return final, "cwd " + final
}

func statusLine(p *execdv1.Process, c *capture, now time.Time, cwdPart string) string {
	parts := []string{statePart(c.state, p, now)}
	if cwdPart != "" {
		parts = append(parts, cwdPart)
	}
	if c.elided > 0 {
		parts = append(parts, fmt.Sprintf("%d bytes elided", c.elided))
	}
	switch {
	case c.state.GetStatus() == execdv1.Status_STATUS_RUNNING:
		parts = append(parts, fmt.Sprintf("next: output(process: %q)", p.GetProcess()))
	case c.elided > 0:
		parts = append(parts, fmt.Sprintf("next: output(process: %q, since: %d)", p.GetProcess(), c.since))
	}
	return "[" + strings.Join(parts, "; ") + "]"
}

func statePart(s *execdv1.State, p *execdv1.Process, now time.Time) string {
	var part string
	switch s.GetStatus() {
	case execdv1.Status_STATUS_RUNNING:
		if p.GetStarted() == nil {
			return "running"
		}
		return "running for " + now.Sub(p.GetStarted().AsTime()).Round(100*time.Millisecond).String()
	case execdv1.Status_STATUS_EXITED:
		part = fmt.Sprintf("exited %d", s.GetExit())
	case execdv1.Status_STATUS_SIGNALED:
		part = "signaled " + s.GetSignal()
	default:
		return "lost"
	}
	if reason := s.GetReason(); reason != execdv1.Reason_REASON_UNSPECIFIED {
		part += " by " + spec(reason)
	}
	if p.GetEnded() != nil {
		part += " after " + p.GetEnded().AsTime().Sub(p.GetStarted().AsTime()).Round(100*time.Millisecond).String()
	}
	return part
}

// spec names an execd value as the spec does: REASON_TIMEOUT is timeout.
func spec(v fmt.Stringer) string {
	_, name, _ := strings.Cut(v.String(), "_")
	return strings.ToLower(name)
}

func refusal(err error) error {
	var refused *execd.Error
	if errors.As(err, &refused) {
		return refuse(refused.Code.String(), "%s", refused.Message)
	}
	return err
}

func (a *Activities) Output(ctx context.Context, input *pb.OutputInput) (_ *pb.OutputResult, err error) {
	defer func() { err = refusal(err) }()
	info := activity.GetInfo(ctx)
	o, err := newOutput(info, input)
	if err != nil {
		return nil, err
	}
	client := execd.Client(a.address)
	process := input.GetArgs().GetProcess()
	if err := holding(ctx, client, process); err != nil {
		return nil, err
	}
	end, err := await(ctx, client, process, input.GetSince(), info.StartedTime.Add(o.wait))
	if err != nil {
		return nil, err
	}
	c, truncated, err := o.read(ctx, client, process, end)
	if err != nil {
		return nil, err
	}
	return c.result(ctx, client, process, input.GetSince(), truncated)
}

func (c *capture) result(ctx context.Context, client execd.Client, process string, since int64, truncated bool) (*pb.OutputResult, error) {
	held, err := client.Info(ctx, &execdv1.InfoRequest{Process: process})
	if err != nil {
		return nil, err
	}
	cursor := c.cursor
	if c.state.GetStatus() == execdv1.Status_STATUS_LOST {
		cursor = since
	}
	return &pb.OutputResult{
		State:     c.state,
		Output:    c.text(statusLine(held, c, time.Now(), "")),
		Cursor:    cursor,
		Truncated: truncated,
	}, nil
}

type output struct {
	from int64
	tail uint32
	wait time.Duration
}

func newOutput(info activity.Info, input *pb.OutputInput) (output, error) {
	args := input.GetArgs()
	if args.Since != nil && args.GetTail() > 0 {
		return output{}, refuse("CODE_INVALID_ARGUMENT", "since and tail exclude each other")
	}
	from := input.GetSince()
	if args.Since != nil {
		from = args.GetSince()
	}
	return output{
		from: from,
		tail: args.GetTail(),
		wait: cutWait(info, time.Duration(args.GetWait())*time.Second),
	}, nil
}

func await(ctx context.Context, client execd.Client, process string, cursor int64, until time.Time) (end int64, err error) {
	for {
		activity.RecordHeartbeat(ctx, process)
		read, err := client.Read(ctx, &execdv1.ReadRequest{Process: process, Cursor: cursor, Wait: durationpb.New(time.Until(until))})
		if err != nil {
			return 0, err
		}
		news := len(read.GetBytes()) > 0 && !bytes.HasPrefix(read.GetBytes(), epilogue)
		if news || read.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING || !time.Now().Before(until) {
			return read.GetEnd(), nil
		}
		cursor = read.GetCursor()
	}
}

func (o output) read(ctx context.Context, client execd.Client, process string, end int64) (*capture, bool, error) {
	if o.tail == 0 {
		c, err := follow(ctx, client, process, o.from, time.Now())
		if err != nil {
			return nil, false, err
		}
		c.cutEpilogue()
		return c, c.elided > 0, nil
	}
	from := max(0, end-tailSize)
	window, err := client.Read(ctx, &execdv1.ReadRequest{Process: process, Cursor: from, Max: tailSize})
	if err != nil {
		return nil, false, err
	}
	c := &capture{head: window.GetBytes(), cursor: window.GetCursor(), state: window.GetState()}
	c.cutEpilogue()
	i := len(bytes.TrimSuffix(c.head, []byte("\n")))
	for range o.tail {
		if i = bytes.LastIndexByte(c.head[:i], '\n'); i < 0 {
			break
		}
	}
	c.head = c.head[i+1:]
	return c, i < 0 && from > 0, nil
}

func (a *Activities) Send(ctx context.Context, input *pb.SendInput) (_ *pb.OutputResult, err error) {
	defer func() { err = refusal(err) }()
	info := activity.GetInfo(ctx)
	s := newSend(info, input)
	client := execd.Client(a.address)
	process := input.GetArgs().GetProcess()
	if err := holding(ctx, client, process); err != nil {
		return nil, err
	}
	if _, err := client.Write(ctx, s.write); err != nil {
		return nil, unwritten(ctx, client, process, err)
	}
	c, err := follow(ctx, client, process, input.GetSince(), info.StartedTime.Add(s.wait))
	if err != nil {
		return nil, err
	}
	c.cutEpilogue()
	return c.result(ctx, client, process, input.GetSince(), c.elided > 0)
}

type send struct {
	write *execdv1.WriteRequest
	wait  time.Duration
}

func newSend(info activity.Info, input *pb.SendInput) send {
	args := input.GetArgs()
	return send{
		write: &execdv1.WriteRequest{
			Process: args.GetProcess(),
			Key:     key(info),
			Bytes:   []byte(args.GetInput()),
			Eof:     args.GetEof(),
		},
		wait: cutWait(info, time.Duration(args.GetWait())*time.Second),
	}
}

func unwritten(ctx context.Context, client execd.Client, process string, err error) error {
	var refused *execd.Error
	if !errors.As(err, &refused) {
		return err
	}
	held, infoErr := client.Info(ctx, &execdv1.InfoRequest{Process: process})
	switch {
	case infoErr != nil:
		return infoErr
	case held.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING:
		return err
	}
	return refuse("CODE_FAILED_PRECONDITION", "process %s is %s", process, statePart(held.GetState(), held, time.Now()))
}

func (a *Activities) Stop(ctx context.Context, args *pb.StopArgs) (_ *pb.StopResult, err error) {
	defer func() { err = refusal(err) }()
	sig, err := newStop(args)
	if err != nil {
		return nil, err
	}
	client := execd.Client(a.address)
	process := args.GetProcess()
	if err := holding(ctx, client, process); err != nil {
		return nil, err
	}
	state, err := signal(ctx, client, process, sig)
	if err == nil && sig == "SIGTERM" && state.GetStatus() == execdv1.Status_STATUS_RUNNING {
		state, err = signal(ctx, client, process, "SIGKILL")
	}
	if err != nil {
		return nil, err
	}
	held, err := client.Info(ctx, &execdv1.InfoRequest{Process: process})
	if err != nil {
		return nil, err
	}
	return &pb.StopResult{
		State:  state,
		Output: statusLine(held, &capture{state: state}, time.Now(), ""),
	}, nil
}

func newStop(args *pb.StopArgs) (string, error) {
	switch args.GetSignal() {
	case "interrupt":
		return "SIGINT", nil
	case "", "term":
		return "SIGTERM", nil
	case "kill":
		return "SIGKILL", nil
	}
	return "", refuse("CODE_INVALID_ARGUMENT", "unknown signal %q", args.GetSignal())
}

// signal sends process sig, and returns its state once it ends or killGrace
// passes.
func signal(ctx context.Context, client execd.Client, process, sig string) (*execdv1.State, error) {
	if _, err := client.Signal(ctx, &execdv1.SignalRequest{Process: process, Signal: sig}); err != nil {
		return nil, err
	}
	until := time.Now().Add(killGrace)
	var cursor int64
	for {
		read, err := client.Read(ctx, &execdv1.ReadRequest{Process: process, Cursor: cursor, Wait: durationpb.New(time.Until(until))})
		if err != nil {
			return nil, err
		}
		if read.GetState().GetStatus() != execdv1.Status_STATUS_RUNNING || !time.Now().Before(until) {
			return read.GetState(), nil
		}
		cursor = read.GetEnd()
		time.Sleep(settle)
	}
}

func holding(ctx context.Context, client execd.Client, process string) error {
	held, err := client.Info(ctx, &execdv1.InfoRequest{Process: process})
	if err != nil {
		return err
	}
	if held.GetState().GetStatus() != execdv1.Status_STATUS_LOST && held.GetHolder() != activity.GetInfo(ctx).WorkflowExecution.ID {
		return refuse("CODE_PERMISSION_DENIED", "process %s is another agent's", process)
	}
	return nil
}

func (a *Activities) Processes(ctx context.Context) (*pb.ProcessesResult, error) {
	list, err := execd.Client(a.address).List(ctx, &execdv1.ListRequest{})
	if err != nil {
		return nil, err
	}
	res := &pb.ProcessesResult{}
	var lines []string
	for _, p := range list.GetProcesses() {
		if p.GetHolder() == activity.GetInfo(ctx).WorkflowExecution.ID {
			res.Processes = append(res.Processes, p)
			lines = append(lines, fmt.Sprintf("%s [%s] %s", p.GetProcess(), statePart(p.GetState(), p, time.Now()), command(p.GetLabel())))
		}
	}
	res.Output = cmp.Or(strings.Join(lines, "\n"), "[no processes]")
	return res, nil
}

func command(label string) string {
	line, _, cut := strings.Cut(label, "\n")
	if len(line) > maxCommand {
		line, cut = strings.ToValidUTF8(line[:maxCommand], ""), true
	}
	if cut {
		line += "…"
	}
	return line
}
