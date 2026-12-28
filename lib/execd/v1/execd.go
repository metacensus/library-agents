// Package execd runs model-chosen commands in the sandbox container for the
// sidecar worker.
package execd

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"

	"google.golang.org/protobuf/encoding/protodelim"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

// maxReply bounds list's reply, the largest: maxProcesses records with two maxField strings each.
const maxReply = 256 << 10

// Error is a refusal the contract names.
type Error struct {
	Code    pb.Code
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("execd: %s: %s", e.Code, e.Message) }

func refuse(code pb.Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Listen listens at unix:PATH, replacing any socket there with one open to every
// UID, or at tcp:HOST:PORT, which has no peer check: whoever reaches the port is
// answered, the sandbox's own commands among them, until service-to-service auth
// gives it one.
func Listen(address string) (net.Listener, error) {
	network, addr, err := split(address)
	if err != nil {
		return nil, err
	}
	if network != "unix" {
		return net.Listen(network, addr) //nolint:noctx // execd binds once, at start, and listens for its life
	}
	_ = os.Remove(addr)                  //nolint:errcheck // clears a socket a prior run left; Listen reports one that remains
	ln, err := net.Listen(network, addr) //nolint:noctx // execd binds once, at start, and listens for its life
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(addr, 0o666); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

func split(address string) (network, addr string, err error) {
	network, addr, _ = strings.Cut(address, ":")
	switch network {
	case "unix":
		return network, addr, nil
	case "tcp":
		if _, port, err := net.SplitHostPort(addr); err == nil && port != "" {
			return network, addr, nil
		}
	}
	return "", "", fmt.Errorf("execd address %q: not unix:PATH or tcp:HOST:PORT", address)
}

// Serve closes a unix: connection not from clientUID, and logs to log what
// it fails to answer or observe.
func Serve(ln net.Listener, clientUID uint32, log *slog.Logger) error {
	return serve(ln, clientUID, newRegistry(log))
}

func serve(ln net.Listener, clientUID uint32, g *registry) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer func() { _ = conn.Close() }()
			if err := answer(conn, clientUID, g); err != nil {
				g.log.Error("execd: connection", "err", err)
			}
		}()
	}
}

func answer(conn net.Conn, clientUID uint32, g *registry) error {
	switch conn := conn.(type) {
	case *net.UnixConn:
		uid, err := peerUID(conn)
		if err != nil {
			return err
		}
		if uid != clientUID {
			return fmt.Errorf("refused uid %d", uid)
		}
	case *net.TCPConn:
	default:
		return fmt.Errorf("refused %T: no peer check", conn)
	}
	req := &pb.Request{}
	if err := protodelim.UnmarshalFrom(bufio.NewReader(conn), req); err != nil {
		return err
	}
	_, err := protodelim.MarshalTo(conn, g.dispatch(req))
	return err
}

func (g *registry) dispatch(req *pb.Request) *pb.Reply {
	g.retire()
	var reply *pb.Reply
	var err error
	switch op := req.GetOperation().(type) {
	case *pb.Request_Spawn:
		var res *pb.SpawnReply
		res, err = g.spawn(op.Spawn)
		reply = &pb.Reply{Operation: &pb.Reply_Spawn{Spawn: res}}
	case *pb.Request_Read:
		var res *pb.ReadReply
		res, err = g.read(op.Read)
		reply = &pb.Reply{Operation: &pb.Reply_Read{Read: res}}
	case *pb.Request_Write:
		var res *pb.State
		res, err = g.write(op.Write)
		reply = &pb.Reply{Operation: &pb.Reply_Write{Write: res}}
	case *pb.Request_Signal:
		var res *pb.State
		res, err = g.signal(op.Signal)
		reply = &pb.Reply{Operation: &pb.Reply_Signal{Signal: res}}
	case *pb.Request_Info:
		reply = &pb.Reply{Operation: &pb.Reply_Info{Info: g.info(op.Info)}}
	case *pb.Request_List:
		reply = &pb.Reply{Operation: &pb.Reply_List{List: g.list()}}
	default:
		err = refuse(pb.Code_CODE_INVALID_ARGUMENT, "no operation")
	}
	var refused *Error
	if errors.As(err, &refused) {
		return &pb.Reply{Operation: &pb.Reply_Error{Error: &pb.Error{Code: refused.Code, Message: refused.Message}}}
	}
	return reply
}

// Client reaches execd at the address it names. Each call treats the reply
// as hostile: bounded in size and by ctx.
type Client string

func (c Client) Spawn(ctx context.Context, req *pb.SpawnRequest) (*pb.SpawnReply, error) {
	return call(ctx, c, &pb.Request{Operation: &pb.Request_Spawn{Spawn: req}}, (*pb.Reply).GetSpawn)
}

func (c Client) Read(ctx context.Context, req *pb.ReadRequest) (*pb.ReadReply, error) {
	res, err := call(ctx, c, &pb.Request{Operation: &pb.Request_Read{Read: req}}, (*pb.Reply).GetRead)
	if err == nil && len(res.GetBytes()) > maxRead {
		return nil, fmt.Errorf("execd reply: %d bytes, past the %d cap", len(res.GetBytes()), maxRead)
	}
	return res, err
}

func (c Client) Write(ctx context.Context, req *pb.WriteRequest) (*pb.State, error) {
	return call(ctx, c, &pb.Request{Operation: &pb.Request_Write{Write: req}}, (*pb.Reply).GetWrite)
}

func (c Client) Signal(ctx context.Context, req *pb.SignalRequest) (*pb.State, error) {
	return call(ctx, c, &pb.Request{Operation: &pb.Request_Signal{Signal: req}}, (*pb.Reply).GetSignal)
}

func (c Client) Info(ctx context.Context, req *pb.InfoRequest) (*pb.Process, error) {
	return call(ctx, c, &pb.Request{Operation: &pb.Request_Info{Info: req}}, (*pb.Reply).GetInfo)
}

func (c Client) List(ctx context.Context, req *pb.ListRequest) (*pb.ListReply, error) {
	return call(ctx, c, &pb.Request{Operation: &pb.Request_List{List: req}}, (*pb.Reply).GetList)
}

func call[T comparable](ctx context.Context, address Client, req *pb.Request, get func(*pb.Reply) T) (T, error) {
	var none T
	network, addr, err := split(string(address))
	if err != nil {
		return none, err
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return none, err
	}
	defer func() { _ = conn.Close() }()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return none, err
		}
	}
	// One write: a server that answered and closed between a prefix and an empty message would break the pipe.
	var frame bytes.Buffer
	if _, err := protodelim.MarshalTo(&frame, req); err != nil {
		return none, err
	}
	if _, err := conn.Write(frame.Bytes()); err != nil {
		return none, err
	}
	reply := &pb.Reply{}
	if err := (protodelim.UnmarshalOptions{MaxSize: maxReply}).UnmarshalFrom(bufio.NewReader(conn), reply); err != nil {
		return none, fmt.Errorf("execd reply: %w", err)
	}
	if e := reply.GetError(); e != nil {
		return none, &Error{Code: e.GetCode(), Message: e.GetMessage()}
	}
	res := get(reply)
	if res == none {
		return none, errors.New("execd reply: answers another operation")
	}
	return res, nil
}

func peerUID(conn *net.UnixConn) (uint32, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var uid uint32
	var uidErr error
	if err := raw.Control(func(fd uintptr) { uid, uidErr = fdPeerUID(int(fd)) }); err != nil {
		return 0, err
	}
	return uid, uidErr
}
