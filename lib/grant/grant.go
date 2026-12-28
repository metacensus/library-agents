// Package grant is what an Operant may reach: sets of kinds, scopes and
// levels, each delivered one way, which its run resolves once at its start
// and records (spec/operant/v1/operant.md#grant). It holds no transport,
// address or key; delivery reads only the recorded grant.
package grant

import (
	"errors"
	"fmt"
	"slices"

	"go.temporal.io/sdk/workflow"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	"github.com/metacensus/library-agents/internal/granted"
)

type Level int

const (
	Read  = Level(operantv1.Level_LEVEL_READ)
	Write = Level(operantv1.Level_LEVEL_WRITE)
)

type Deliver int

const (
	Placed    = Deliver(operantv1.Deliver_DELIVER_PLACED)
	OnRequest = Deliver(operantv1.Deliver_DELIVER_ON_REQUEST)
	// Custody is read through Of.
	Custody = Deliver(operantv1.Deliver_DELIVER_CUSTODY)
)

type Access struct {
	Kind, Scope string
	Level       Level
	Deliver     Deliver
}

type Set struct {
	Name   string
	Access []Access
}

// Grant is the sets resolved for one run, recorded when it starts: each
// set's name, and every set's Access, in the order the Operant lists them.
type Grant struct {
	Sets   []string
	Access []Access
}

// Validate refuses what Register refuses of Grants (spec Type).
func Validate(sets []Set) error {
	names := map[string]bool{}
	for i, s := range sets {
		switch {
		case s.Name == "":
			return fmt.Errorf("set %d has no name", i+1)
		case names[s.Name]:
			return fmt.Errorf("set %s is named twice", s.Name)
		case len(s.Access) == 0:
			return fmt.Errorf("set %s has no Access", s.Name)
		}
		names[s.Name] = true
		for j, a := range s.Access {
			if err := a.validate(); err != nil {
				return fmt.Errorf("set %s, access %d: %w", s.Name, j+1, err)
			}
		}
	}
	return nil
}

func (a Access) validate() error {
	switch {
	case a.Kind == "":
		return errors.New("no kind")
	case a.Scope == "":
		return errors.New("no scope")
	case a.Level != Read && a.Level != Write:
		return fmt.Errorf("level %d is neither Read nor Write", a.Level)
	case !slices.Contains([]Deliver{Placed, OnRequest, Custody}, a.Deliver):
		return fmt.Errorf("deliver %d is none of Placed, OnRequest and Custody", a.Deliver)
	case a.Level == Write && a.Deliver == Placed:
		return errors.New("a Write delivered Placed: Write is valid only on request or by custody")
	}
	return nil
}

// Of is the recorded grant of the run ctx belongs to, every set's Access in
// order, for workflow code: Prepare, a check and After. It is nil in a run
// that holds none, in a Tool's Call, and in a provider's Stage and Admit.
func Of(ctx workflow.Context) []Access {
	g, _ := ctx.Value(granted.Key{}).(Grant)
	return slices.Clone(g.Access)
}
