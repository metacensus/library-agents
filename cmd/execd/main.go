package main

import (
	"bytes"
	"errors"
	"flag"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/metacensus/library-api/go/kit"

	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

func main() {
	address := flag.String("address", "", "where to listen: unix:PATH or tcp:HOST:PORT")
	clientUID := flag.Uint("client-uid", 0, "the one UID answered at a unix: address; never root")
	sealProbe := flag.Bool("seal-probe", false, "try each way out of a sealed sandbox, print a line per attempt, and exit")
	flag.Parse()
	if *sealProbe {
		probeSeal(os.Stdout, sealAttempts(os.Getenv), sealTimeout)
		return
	}
	log := kit.NewLogger(os.Stderr)
	if *address == "" || *clientUID == 0 {
		fail(log, "usage: execd -address ADDRESS -client-uid UID", nil)
	}
	if os.Getpid() == 1 {
		reapWhileServing(log)
	}
	ln, err := execd.Listen(*address)
	if err != nil {
		fail(log, "listen", err)
	}
	fail(log, "serve", execd.Serve(ln, uint32(*clientUID), log))
}

// fail logs msg and err, and exits 1.
func fail(log *slog.Logger, msg string, err error) {
	log.Error(msg, "err", err)
	os.Exit(1)
}

// reapWhileServing reaps the orphans PID 1 inherits, and serves from a child
// so the reaper cannot take the exit statuses os/exec waits for. A server that
// exits on its own, as one that cannot start does, is not replaced.
func reapWhileServing(log *slog.Logger) {
	self, err := os.Executable()
	if err != nil {
		fail(log, "find execd's own binary", err)
	}
	for {
		server := exec.Command(self, os.Args[1:]...) //nolint:noctx // the server runs until it exits or a signal ends it, never until a context ends
		server.Stdout, server.Stderr = os.Stdout, os.Stderr
		if err := server.Start(); err != nil {
			fail(log, "start the server", err)
		}
		status := reapUntil(log, server.Process.Pid)
		if !status.Signaled() {
			os.Exit(status.ExitStatus())
		}
		log.Warn("server signalled; restarting", "signal", status.Signal().String())
		for {
			ppids, err := parents("/proc")
			if err != nil {
				fail(log, "find the server's descendants", err) // ending PID 1 ends them all
			}
			for _, pid := range descendants(ppids) {
				_ = syscall.Kill(pid, syscall.SIGKILL) //nolint:errcheck // a descendant that has exited already needs no kill
			}
			pid, _, err := reap(0)
			for pid > 0 {
				pid, _, err = reap(syscall.WNOHANG)
			}
			if errors.Is(err, syscall.ECHILD) {
				break
			}
		}
	}
}

func reapUntil(log *slog.Logger, pid int) syscall.WaitStatus {
	for {
		reaped, status, err := reap(0)
		if err != nil {
			fail(log, "reap", err)
		}
		if reaped == pid {
			return status
		}
	}
}

func reap(options int) (int, syscall.WaitStatus, error) {
	var status syscall.WaitStatus
	for {
		pid, err := syscall.Wait4(-1, &status, options, nil)
		if !errors.Is(err, syscall.EINTR) {
			return pid, status, err
		}
	}
}

// parents reads each process's ppid from proc, skipping one that exits mid-read.
func parents(proc string) (map[int]int, error) {
	entries, err := os.ReadDir(proc)
	if err != nil {
		return nil, err
	}
	ppids := map[int]int{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		stat, err := os.ReadFile(filepath.Join(proc, e.Name(), "stat"))
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if ppid, ok := parent(stat); ok {
			ppids[pid] = ppid
		}
	}
	return ppids, nil
}

// parent reads the ppid from a /proc/<pid>/stat, "pid (comm) state ppid ...".
// A process exiting mid-read can leave it short.
func parent(stat []byte) (int, bool) {
	f := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
	if len(f) < 2 {
		return 0, false
	}
	ppid, err := strconv.Atoi(f[1])
	return ppid, err == nil
}

// descendants spares what kubectl exec started: its parents lead outside the container.
func descendants(parents map[int]int) []int {
	var pids []int
	for pid, ancestor := range parents {
		for n := len(parents); ancestor > 1 && n > 0; n-- {
			ancestor = parents[ancestor]
		}
		if ancestor != 0 {
			pids = append(pids, pid)
		}
	}
	return pids
}
