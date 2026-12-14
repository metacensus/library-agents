package main

import (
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
