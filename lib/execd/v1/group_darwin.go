package execd

import (
	"slices"

	"golang.org/x/sys/unix"
)

const (
	siStatus = 20
	sZomb    = 5
)

func groupRuns(pgid int) (bool, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(procs, func(p unix.KinfoProc) bool { return p.Proc.P_stat != sZomb }), nil
}
