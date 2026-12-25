package execd

import (
	"os"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
)

func openTerminal() (ours, theirs *os.File, err error) {
	ptmx, theirs, err := pty.Open()
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = ptmx.Close() }() //nolint:errcheck // ours duplicates it, and holds the terminal open
	if err = pty.Setsize(ptmx, &pty.Winsize{Rows: 24, Cols: 80}); err == nil {
		ours, err = nonblocking(ptmx)
	}
	if err != nil {
		_ = theirs.Close() //nolint:errcheck // the error returned is the one that ended the open
		return nil, nil, err
	}
	return ours, theirs, nil
}

// nonblocking duplicates f's descriptor non-blocking, so that closing it frees
// a read in flight; pty.Open's blocks.
func nonblocking(f *os.File) (*os.File, error) {
	fd, err := unix.FcntlInt(f.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		_ = unix.Close(fd) //nolint:errcheck // the error returned is the one that ended the duplicate
		return nil, err
	}
	return os.NewFile(uintptr(fd), f.Name()), nil
}

// terminal is a pty's stdin, whose Close types Ctrl-D: closing the pty itself
// would hang up its process.
type terminal struct{ *os.File }

func (t terminal) Close() error {
	_, err := t.Write([]byte{4})
	return err
}
