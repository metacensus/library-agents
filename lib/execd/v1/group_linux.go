package execd

import (
	"bytes"
	"os"
	"strconv"
	"strings"
)

const siStatus = 24

func groupRuns(pgid int) bool {
	procs, _ := os.ReadDir("/proc")
	want := strconv.Itoa(pgid)
	for _, p := range procs {
		stat, err := os.ReadFile("/proc/" + p.Name() + "/stat")
		if err != nil {
			continue
		}
		// pid (comm) state ppid pgrp ...
		f := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
		if len(f) > 2 && f[0] != "Z" && f[2] == want {
			return true
		}
	}
	return false
}
