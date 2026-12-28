package grant

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	read := Access{Kind: "blob", Scope: "papers/*", Level: Read, Deliver: Placed}
	with := func(edit func(*Access)) []Set {
		a := read
		edit(&a)
		return []Set{{Name: "papers", Access: []Access{a}}}
	}
	tests := []struct {
		name    string
		sets    []Set
		wantErr string
	}{
		{name: "success - no sets"},
		{name: "success - Read placed", sets: with(func(*Access) {})},
		{name: "success - Read on request", sets: with(func(a *Access) { a.Deliver = OnRequest })},
		{name: "success - Read by custody", sets: with(func(a *Access) { a.Deliver = Custody })},
		{name: "success - Write on request", sets: with(func(a *Access) { a.Level, a.Deliver = Write, OnRequest })},
		{name: "success - Write by custody", sets: with(func(a *Access) { a.Level, a.Deliver = Write, Custody })},
		{name: "error - a set with no name", sets: []Set{{Access: []Access{read}}}, wantErr: "set 1 has no name"},
		{name: "error - a set named twice", sets: []Set{{Name: "papers", Access: []Access{read}}, {Name: "papers", Access: []Access{read}}}, wantErr: "set papers is named twice"},
		{name: "error - a set with no Access", sets: []Set{{Name: "papers"}}, wantErr: "set papers has no Access"},
		{name: "error - an Access with no kind", sets: with(func(a *Access) { a.Kind = "" }), wantErr: "set papers, access 1: no kind"},
		{name: "error - an Access with no scope", sets: with(func(a *Access) { a.Scope = "" }), wantErr: "set papers, access 1: no scope"},
		{name: "error - a level unset", sets: with(func(a *Access) { a.Level = 0 }), wantErr: "level 0 is neither Read nor Write"},
		{name: "error - a level past its constants", sets: with(func(a *Access) { a.Level = 3 }), wantErr: "level 3 is neither Read nor Write"},
		{name: "error - a delivery unset", sets: with(func(a *Access) { a.Deliver = 0 }), wantErr: "deliver 0 is none of"},
		{name: "error - a delivery past its constants", sets: with(func(a *Access) { a.Deliver = 4 }), wantErr: "deliver 4 is none of"},
		{name: "error - Write placed", sets: with(func(a *Access) { a.Level = Write }), wantErr: "Write is valid only on request or by custody"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(tt.sets)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("got %v, want none", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want %q", err, tt.wantErr)
			}
		})
	}
}
