package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDescendants(t *testing.T) {
	tests := []struct {
		name    string
		parents map[int]int
		want    []int
	}{
		{
			name:    "success - every process descended from PID 1 is taken",
			parents: map[int]int{1: 0, 7: 1, 8: 7, 9: 8},
			want:    []int{7, 8, 9},
		},
		{
			name:    "success - what kubectl exec started is left, its children too",
			parents: map[int]int{1: 0, 20: 0, 21: 20},
		},
		{
			name:    "success - a loop a pid reissued mid-scan closes is taken",
			parents: map[int]int{1: 0, 300: 301, 301: 300},
			want:    []int{300, 301},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := descendants(tt.parents)
			slices.Sort(got)
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParent(t *testing.T) {
	tests := []struct {
		name   string
		stat   string
		want   int
		wantOK bool
	}{
		{name: "success - the ppid follows the state", stat: "42 (sh) S 7 42 42 0", want: 7, wantOK: true},
		{name: "success - a comm holding spaces and parentheses", stat: "42 (a) b (c) S 7 42", want: 7, wantOK: true},
		{name: "error - a read cut short after the state", stat: "42 (sh) S"},
		{name: "error - an empty read", stat: ""},
		{name: "error - a ppid that is not a number", stat: "42 (sh) S x"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := parent([]byte(tt.stat))
			if got != tt.want || ok != tt.wantOK {
				t.Errorf("got %d, %t, want %d, %t", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestParents(t *testing.T) {
	tests := []struct {
		name    string
		stats   map[string]string // a directory per entry, holding stat where the value is set
		missing bool
		want    map[int]int
		wantErr bool
	}{
		{
			name:  "success - each process's ppid, past entries that are no process or exited mid-read",
			stats: map[string]string{"1": "1 (init) S 0 1 1", "7": "7 (sh) S 1 7 7", "self": "", "9": ""},
			want:  map[int]int{1: 0, 7: 1},
		},
		{name: "error - a process table that cannot be read", missing: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := t.TempDir()
			if tt.missing {
				proc = filepath.Join(proc, "absent")
			}
			for name, stat := range tt.stats {
				if err := os.Mkdir(filepath.Join(proc, name), 0o755); err != nil {
					t.Fatal(err)
				}
				if stat == "" {
					continue
				}
				if err := os.WriteFile(filepath.Join(proc, name, "stat"), []byte(stat), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			got, err := parents(proc)
			if (err != nil) != tt.wantErr || !maps.Equal(got, tt.want) {
				t.Errorf("got %v, %v; want %v, error %t", got, err, tt.want, tt.wantErr)
			}
		})
	}
}
