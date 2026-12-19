package bound

import (
	"strings"
	"testing"
)

func TestJoin(t *testing.T) {
	tests := []struct {
		name       string
		head, tail string
		n          int64
		want       string
	}{
		{name: "success - nothing elided joins head and tail under the line", head: "a\n", tail: "b", want: "a\nb\n[line]"},
		{name: "success - elided bytes are marked between head and tail", head: "a", tail: "b", n: 5, want: "a\n[5 bytes elided]\nb\n[line]"},
		{name: "success - a rune cut at either end is replaced", head: "\xc3", tail: "b", want: "\uFFFDb\n[line]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Join(tt.head, tt.tail, tt.n, "[line]"); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestElide(t *testing.T) {
	a, b, c := strings.Repeat("a", HeadSize), strings.Repeat("b", 100), strings.Repeat("c", TailSize)
	tests := []struct {
		name  string
		pages []string
		span  int64
		want  string
	}{
		{
			name:  "success - pages within the ceiling keep every body, under the last status line",
			pages: []string{"one\n[running]", "two\n[exited 1]"},
			span:  8,
			want:  "one\ntwo\n[exited 1]",
		},
		{
			name:  "success - a page past the ceiling keeps its head and tail, the span between counted",
			pages: []string{a + b + c + "\n[exited 1]"},
			span:  int64(len(a+b+c)) + 1,
			want:  a + "\n[101 bytes elided]\n" + strings.Repeat("c", TailSize-1) + "\n[exited 1]",
		},
		{
			name:  "success - a page's own marker falls in the span, and stays out of the kept text",
			pages: []string{a + "\n[5000 bytes elided]\n" + b + "\n[running]", "two\n[exited 1]"},
			span:  int64(len(a)) + 5000 + int64(len(b)) + 1 + 4,
			want:  a + "\n[5000 bytes elided]\n" + b + "\ntwo\n[exited 1]",
		},
		{
			name:  "success - the tail ends at the last page's marker",
			pages: []string{a + "\n[running]", "x\n[1 bytes elided]\n" + b + "\n[exited 1]"},
			span:  int64(len(a)) + 1 + 2 + 1 + int64(len(b)) + 1,
			want:  a + "\n[4 bytes elided]\n" + b + "\n[exited 1]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Elide(tt.pages, tt.span); got != tt.want {
				t.Errorf("got %d bytes, %q…%q; want %d, %q…%q", len(got), got[:min(40, len(got))], got[max(0, len(got)-40):],
					len(tt.want), tt.want[:min(40, len(tt.want))], tt.want[max(0, len(tt.want)-40):])
			}
		})
	}
}

func TestFrom(t *testing.T) {
	tests := []struct {
		name      string
		doc       string
		first     uint64
		want      string
		wantTotal uint64
		wantErr   string
	}{
		{name: "error - an offset past the last line", doc: "a\nb\n", first: 3, wantErr: "offset 3 is past line 2, the last of f"},
		{name: "error - an offset past an empty file's first line", doc: "", first: 2, wantErr: "offset 2 is past line 0, the last of f"},
		{name: "success - an empty file reads from its first line", doc: "", first: 1, want: ""},
		{name: "success - an unended last line counts", doc: "a\nb\nc", first: 2, want: "b\nc", wantTotal: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, total, err := From([]byte(tt.doc), tt.first, "f")
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("got %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || string(got) != tt.want || total != tt.wantTotal {
				t.Errorf("got %q, %d, %v; want %q, %d", got, total, err, tt.want, tt.wantTotal)
			}
		})
	}
}
