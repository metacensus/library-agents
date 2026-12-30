package execd

import (
	"cmp"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

const (
	bufferSize   = 1 << 20
	maxProcesses = 64
	retention    = time.Hour
	// maxWait keeps a read under the Command toolset's 30s heartbeat timeout.
	maxWait  = 20 * time.Second
	maxRead  = 32 << 10
	maxField = 1 << 10
	// drain is how long a group may hold its output open past its leader's exit.
	drain = time.Second
)

type registry struct {
	mu        sync.Mutex
	records   map[string]*record
	keys      map[string]*record
	now       func() time.Time
	kill      func(pid int, sig syscall.Signal) error
	waitid    func(pid int, info *siginfo, options int) (code int32, err error)
	groupRuns func(pgid int) (bool, error)
	copy      func(dst io.Writer, src io.Reader) (int64, error)
	wait      func(cmd *exec.Cmd) error
	log       *slog.Logger
}

func newRegistry(log *slog.Logger) *registry {
	return &registry{
		log: log, records: map[string]*record{}, keys: map[string]*record{}, now: time.Now, kill: syscall.Kill,
		waitid: waitid, groupRuns: groupRuns, copy: io.Copy, wait: (*exec.Cmd).Wait,
	}
}

// record is one process's output and state, fed by Write and exit from any source.
type record struct {
	reg            *registry
	id, key        string
	holder, label  string
	started, ended time.Time
	pgid           int // 0: no group to signal
	stdin          io.WriteCloser
	wrote          map[string]bool
	out            []byte
	end            int64
	state          *pb.State
	changed        chan struct{}
}

func (r *record) Write(p []byte) (int, error) {
	r.reg.mu.Lock()
	defer r.reg.mu.Unlock()
	r.out = append(r.out, p...)
	if over := len(r.out) - bufferSize; over > 0 {
		r.out = r.out[over:]
	}
	r.end += int64(len(p))
	r.notify()
	return len(p), nil
}

// exit ends the record as s, the leader's end as observed, if any; where fault
// is set, it ends faulted, keeping what s observed. The end never changes after.
func (r *record) exit(s *pb.State, fault error) {
	r.reg.mu.Lock()
	defer r.reg.mu.Unlock()
	r.ended = r.reg.now()
	if s == nil {
		s = &pb.State{}
	}
	if fault != nil {
		r.log(fault)
		s.Status = pb.Status_STATUS_FAULTED
	}
	s.Reason = r.state.GetReason()
	r.state = s
	r.notify()
}

// log logs what execd failed to observe of r.
func (r *record) log(err error) { r.reg.log.Error("execd: process fault", "process", r.id, "err", err) }

func (r *record) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *record) kill(sig syscall.Signal, reason pb.Reason) (*pb.State, error) {
	r.reg.mu.Lock()
	defer r.reg.mu.Unlock()
	if r.ended.IsZero() {
		if r.pgid == 0 {
			return nil, refuse(pb.Code_CODE_FAILED_PRECONDITION, "process %s has no group to signal", r.id)
		}
		r.state.Reason = reason
	}
	if r.pgid != 0 {
		_ = r.reg.kill(-r.pgid, sig) //nolint:errcheck // a group that has exited already needs no signal
	}
	return proto.CloneOf(r.state), nil
}

func (r *record) process() *pb.Process {
	p := &pb.Process{
		Process: r.id, Holder: r.holder, Label: r.label,
		Started: timestamppb.New(r.started), End: r.end,
		State: proto.CloneOf(r.state),
	}
	if !r.ended.IsZero() {
		p.Ended = timestamppb.New(r.ended)
	}
	return p
}

func lost() *pb.State { return &pb.State{Status: pb.Status_STATUS_LOST} }

// add holds a new record, running, with no group. Callers hold mu.
func (g *registry) add(holder, label string) (*record, error) {
	if len(holder) > maxField || len(label) > maxField {
		return nil, refuse(pb.Code_CODE_INVALID_ARGUMENT, "holder and label are at most %d bytes", maxField)
	}
	if len(g.records) >= maxProcesses {
		var first *record
		for _, r := range g.records {
			if r.done() && (first == nil || r.ended.Before(first.ended)) {
				first = r
			}
		}
		if first == nil {
			return nil, refuse(pb.Code_CODE_RESOURCE_EXHAUSTED, "all %d processes or their groups run", maxProcesses)
		}
		g.drop(first)
	}
	r := &record{
		reg: g, id: rand.Text(), holder: holder, label: label, started: g.now(),
		state: &pb.State{Status: pb.Status_STATUS_RUNNING}, changed: make(chan struct{}), wrote: map[string]bool{},
	}
	g.records[r.id] = r
	return r, nil
}

func (g *registry) retire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, r := range g.records {
		if r.done() && g.now().Sub(r.ended) > retention {
			g.drop(r)
		}
	}
}

// done is whether r has ended and holds no group that may still run. Callers hold mu.
func (r *record) done() bool { return !r.ended.IsZero() && r.pgid == 0 }

func (g *registry) drop(r *record) {
	delete(g.records, r.id)
	delete(g.keys, r.key)
}

func (g *registry) spawn(req *pb.SpawnRequest) (*pb.SpawnReply, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r := g.keys[req.GetKey()]; r != nil {
		return &pb.SpawnReply{Process: r.id}, nil
	}
	if len(req.GetArgv()) == 0 {
		return nil, refuse(pb.Code_CODE_INVALID_ARGUMENT, "no argv")
	}
	if _, ok := pb.Stdin_name[int32(req.GetStdin())]; !ok {
		return nil, refuse(pb.Code_CODE_UNIMPLEMENTED, "stdin %s", req.GetStdin())
	}
	if err := checkCwd(req.GetCwd()); err != nil {
		return nil, err
	}
	r, err := g.add(req.GetHolder(), req.GetLabel())
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(req.GetArgv()[0], req.GetArgv()[1:]...) //nolint:noctx // a spawned process outlives the request that spawns it, and ends by its own exit or a Signal request
	cmd.Dir = req.GetCwd()
	cmd.Env = os.Environ() //nolint:forbidigo // a process starts with its parent's environment; this is not config
	for k, v := range req.GetEnv() {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := r.start(cmd, req.GetStdin())
	if err != nil {
		g.drop(r)
		return nil, refuse(pb.Code_CODE_INVALID_ARGUMENT, "%v", err)
	}
	r.pgid = cmd.Process.Pid
	if req.GetKey() != "" {
		r.key = req.GetKey()
		g.keys[r.key] = r
	}
	stop := func() bool { return false }
	if t := req.GetTimeout(); t != nil {
		stop = time.AfterFunc(t.AsDuration(), func() { _, _ = r.kill(syscall.SIGKILL, pb.Reason_REASON_TIMEOUT) }).Stop //nolint:errcheck // the kill's outcome reaches the client through the record's state
	}
	copied := make(chan struct{})
	var copyErr error
	go func() {
		_, err := g.copy(r, out)
		copyErr = copyFault(err, req.GetStdin() == pb.Stdin_STDIN_PTY)
		close(copied)
	}()
	go func() {
		leader, waitErr := g.peekExit(cmd.Process.Pid)
		if req.GetStdin() == pb.Stdin_STDIN_PIPE {
			_ = r.stdin.Close() //nolint:errcheck // an unbuffered pipe's write end; what was written has reached the child
		}
		select {
		case <-copied:
		case <-time.After(drain):
		}
		_ = out.Close() //nolint:errcheck // the read end, drained or given up on, holds nothing more
		<-copied
		r.exit(leader, errors.Join(waitErr, copyErr))
		g.holdGroup(r, cmd.Process.Pid)
		stop()
		if err := g.wait(cmd); err != nil && !errors.As(err, new(*exec.ExitError)) {
			r.log(fmt.Errorf("reap: %w", err))
		}
	}()
	return &pb.SpawnReply{Process: r.id, Created: true}, nil
}

// copyFault is err unless it ends a copy as output ends: at EOF, at the close
// after drain, or, from a terminal, with EIO once its every holder has closed it.
func copyFault(err error, tty bool) error {
	if err == nil || errors.Is(err, os.ErrClosed) || tty && errors.Is(err, syscall.EIO) {
		return nil
	}
	return fmt.Errorf("copy output: %w", err)
}

// holdGroup keeps r's group to signal while any member of it may run: a group
// execd cannot read is held as running, and the failed read logged.
func (g *registry) holdGroup(r *record, pgid int) {
	for failing := false; ; time.Sleep(time.Second) {
		runs, err := g.groupRuns(pgid)
		if err != nil && !failing {
			r.log(fmt.Errorf("read the process table: %w", err))
		}
		failing = err != nil
		if !runs && !failing {
			break
		}
	}
	g.mu.Lock()
	r.pgid = 0
	g.mu.Unlock()
}

// checkCwd refuses a cwd that is no directory, which Go would otherwise report under argv[0].
func checkCwd(cwd string) error {
	if cwd == "" {
		return nil
	}
	info, err := os.Stat(cwd)
	if err != nil {
		return refuse(pb.Code_CODE_INVALID_ARGUMENT, "cwd %s: %v", cwd, cmp.Or(errors.Unwrap(err), err))
	}
	if !info.IsDir() {
		return refuse(pb.Code_CODE_INVALID_ARGUMENT, "cwd %s: not a directory", cwd)
	}
	return nil
}

func (r *record) start(cmd *exec.Cmd, mode pb.Stdin) (out *os.File, err error) {
	var child *os.File
	if mode == pb.Stdin_STDIN_PTY {
		out, child, err = openTerminal()
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	} else {
		out, child, err = os.Pipe()
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = child.Close() }() //nolint:errcheck // the started process holds its own copy of the child's end
	cmd.Stdout, cmd.Stderr = child, child
	switch mode {
	case pb.Stdin_STDIN_PTY:
		cmd.Stdin, r.stdin = child, terminal{out}
	case pb.Stdin_STDIN_PIPE:
		r.stdin, err = cmd.StdinPipe()
	}
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		_ = out.Close() //nolint:errcheck // the error returned is the one that ended the start
		return nil, err
	}
	return out, nil
}

type siginfo [128]byte

const (
	pPID       = 1
	cldExited  = 1
	cldKilled  = 2
	cldDumped  = 3
	cldStopped = 5
	siCode     = 8
)

// peekExit waits for pid to exit and returns how, leaving it a zombie so that
// no other process or group takes its id.
func (g *registry) peekExit(pid int) (*pb.State, error) {
	var info siginfo
	code, err := g.waitid(pid, &info, unix.WEXITED|unix.WNOWAIT)
	for err == nil && code == cldStopped { // darwin's waitid reports a stop too, until a wait for stops takes it
		if _, err = g.waitid(pid, &info, unix.WSTOPPED|unix.WNOHANG); err == nil {
			code, err = g.waitid(pid, &info, unix.WEXITED|unix.WNOWAIT)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("wait for %d: %w", pid, err)
	}
	status := *(*int32)(unsafe.Pointer(&info[siStatus]))
	switch code {
	case cldExited:
		return &pb.State{Status: pb.Status_STATUS_EXITED, Exit: status}, nil
	case cldKilled, cldDumped:
		return &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: unix.SignalName(syscall.Signal(status))}, nil
	}
	return nil, fmt.Errorf("wait for %d: code %d", pid, code)
}

func waitid(pid int, info *siginfo, options int) (int32, error) {
	for {
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, pPID, uintptr(pid), uintptr(unsafe.Pointer(info)), uintptr(options), 0, 0)
		if errno == 0 {
			return *(*int32)(unsafe.Pointer(&info[siCode])), nil
		}
		if errno != syscall.EINTR {
			return 0, errno
		}
	}
}

func (g *registry) read(req *pb.ReadRequest) (*pb.ReadReply, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	r := g.records[req.GetProcess()]
	if r == nil {
		return &pb.ReadReply{State: lost()}, nil
	}
	cursor := req.GetCursor()
	if cursor < 0 || cursor > r.end {
		return nil, refuse(pb.Code_CODE_OUT_OF_RANGE, "cursor %d outside [0, %d]", cursor, r.end)
	}
	if wait := min(req.GetWait().AsDuration(), maxWait); cursor == r.end && r.ended.IsZero() && wait > 0 {
		changed := r.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-time.After(wait):
		}
		g.mu.Lock()
	}
	n := int64(req.GetMax())
	if n == 0 || n > maxRead {
		n = maxRead
	}
	oldest := r.end - int64(len(r.out))
	from := max(cursor, oldest)
	to := min(from+n, r.end)
	return &pb.ReadReply{
		Bytes:   slices.Clone(r.out[from-oldest : to-oldest]),
		Cursor:  to,
		End:     r.end,
		Dropped: from > cursor,
		State:   proto.CloneOf(r.state),
	}, nil
}

func (g *registry) signal(req *pb.SignalRequest) (*pb.State, error) {
	sig := unix.SignalNum(req.GetSignal())
	if sig == 0 {
		return nil, refuse(pb.Code_CODE_INVALID_ARGUMENT, "unknown signal %q", req.GetSignal())
	}
	g.mu.Lock()
	r := g.records[req.GetProcess()]
	g.mu.Unlock()
	if r == nil {
		return lost(), nil
	}
	return r.kill(sig, pb.Reason_REASON_STOP)
}

func (g *registry) write(req *pb.WriteRequest) (*pb.State, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	r := g.records[req.GetProcess()]
	switch {
	case r == nil:
		return nil, refuse(pb.Code_CODE_FAILED_PRECONDITION, "process %s is lost", req.GetProcess())
	case r.wrote[req.GetKey()]:
		return proto.CloneOf(r.state), nil
	case !r.ended.IsZero():
		return nil, refuse(pb.Code_CODE_FAILED_PRECONDITION, "process %s has ended", r.id)
	case r.stdin == nil:
		return nil, refuse(pb.Code_CODE_FAILED_PRECONDITION, "process %s has no stdin", r.id)
	}
	stdin := r.stdin
	if req.GetKey() != "" {
		r.wrote[req.GetKey()] = true
	}
	g.mu.Unlock()
	_, err := stdin.Write(req.GetBytes())
	if err == nil && req.GetEof() {
		err = stdin.Close()
	}
	g.mu.Lock()
	if err != nil {
		delete(r.wrote, req.GetKey())
		return nil, refuse(pb.Code_CODE_FAILED_PRECONDITION, "process %s stdin: %v", r.id, err)
	}
	return proto.CloneOf(r.state), nil
}

func (g *registry) info(req *pb.InfoRequest) *pb.Process {
	g.mu.Lock()
	defer g.mu.Unlock()
	if r := g.records[req.GetProcess()]; r != nil {
		return r.process()
	}
	return &pb.Process{Process: req.GetProcess(), State: lost()}
}

func (g *registry) list() *pb.ListReply {
	g.mu.Lock()
	defer g.mu.Unlock()
	records := slices.SortedFunc(maps.Values(g.records), func(a, b *record) int {
		return cmp.Or(a.started.Compare(b.started), strings.Compare(a.id, b.id))
	})
	processes := make([]*pb.Process, len(records))
	for i, r := range records {
		processes[i] = r.process()
	}
	return &pb.ListReply{Processes: processes}
}
