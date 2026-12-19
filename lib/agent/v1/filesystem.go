package agent

import (
	"slices"

	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Filesystem reads and edits the sandbox's text files
// (spec/sandbox/v1/filesystem-toolset.md), relative to the working directory
// under CwdKey.
var Filesystem = load(filesystemName, map[string]binding{
	"read":   bind(read, "path"),
	"list":   bind(list),
	"search": bind(search, "pattern"),
	"write":  bind(write, "path", "content"),
	"edit":   bind(edit, "path", "new"),
})

// FilesystemRead is Filesystem's read, list and search, under Filesystem's
// name: the sidecar that serves "filesystem" serves it. A Def offers one of
// the two.
var FilesystemRead = Toolset{
	Name:     filesystemName,
	ReadOnly: true,
	Tools:    slices.DeleteFunc(slices.Clone(Filesystem.Tools), func(t Tool) bool { return t.Name == "write" || t.Name == "edit" }),
}

const filesystemName = "filesystem"

func read(ctx workflow.Context, s *Session, args *sandboxv1.ReadArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Read(ctx, &sandboxv1.ReadInput{Args: args, Cwd: cwd}, sandboxv1.NewReadActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func list(ctx workflow.Context, s *Session, args *sandboxv1.ListArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.List(ctx, &sandboxv1.ListInput{Args: args, Cwd: cwd}, sandboxv1.NewListActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func search(ctx workflow.Context, s *Session, args *sandboxv1.SearchArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Search(ctx, &sandboxv1.SearchInput{Args: args, Cwd: cwd}, sandboxv1.NewSearchActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func write(ctx workflow.Context, s *Session, args *sandboxv1.WriteArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Write(ctx, &sandboxv1.WriteInput{Args: args, Cwd: cwd}, sandboxv1.NewWriteActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func edit(ctx workflow.Context, s *Session, args *sandboxv1.EditArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	r, err := sandboxv1.Edit(ctx, &sandboxv1.EditInput{Args: args, Cwd: cwd}, sandboxv1.NewEditActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	return &agentv1.ToolOutput{Output: r.GetOutput()}, err
}

func workingDirectory(s *Session) (string, error) {
	var cwd agentv1.WorkingDirectory
	err := s.Load(CwdKey, &cwd)
	return cwd.GetPath(), err
}
