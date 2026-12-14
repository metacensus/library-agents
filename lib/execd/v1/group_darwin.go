package execd

import (
	"slices"

	"golang.org/x/sys/unix"
)

const (
	siStatus = 20
	sZomb    = 5
)

func groupRuns(pgid int) bool {
	procs, _ := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	return slices.ContainsFunc(procs, func(p unix.KinfoProc) bool { return p.Proc.P_stat != sZomb })
}
