// Package plugin is a toolset as an application writes one: its own module,
// importing only the library's exported packages.
package plugin

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/wrapperspb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

const countName = "count"

var Count = agent.Toolset{Name: countName, Tools: []agent.Tool{
	agent.New(countName, "Counts the words of a text, and of every text counted so far.",
		`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`, count),
}}

// Rules guards the toolset: count runs once per Session, read from the state
// its last call saved.
var Rules = []agent.Rule{
	agent.Guard(countName, func(s agent.Scope, _ *agentv1.Instructions) error {
		if s.Load(countName, &wrapperspb.Int64Value{}) {
			return agent.Refuse("%s has already counted", s.Operant)
		}
		return nil
	}),
}

func count(ctx workflow.Context, s *agent.Session, args *agentv1.Instructions) (*agentv1.ToolOutput, error) {
	var total wrapperspb.Int64Value
	if err := s.Load(countName, &total); err != nil {
		return nil, err
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{TaskQueue: s.Sandbox.GetTaskQueue(), ScheduleToCloseTimeout: time.Minute})
	var words int64
	if err := workflow.ExecuteActivity(ctx, CountWords, args.GetText()).Get(ctx, &words); err != nil {
		return nil, err
	}
	total.Value += words
	return &agentv1.ToolOutput{Output: fmt.Sprintf("%d words, %d so far", words, total.Value)}, s.Save(countName, &total)
}

func CountWords(_ context.Context, text string) (int64, error) {
	return int64(len(strings.Fields(text))), nil
}

func RegisterActivities(w worker.ActivityRegistry) {
	w.RegisterActivity(CountWords)
}
