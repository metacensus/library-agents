package agent

import (
	"encoding/base64"
	"fmt"
	"slices"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Filesystem reads the sandbox's files and edits its text files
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
	Tools:    pick(Filesystem, "read", "list", "search"),
}

// pick is the named tools of set, in the order named; a name set lacks panics.
func pick(set Toolset, names ...string) []Tool {
	tools := make([]Tool, 0, len(names))
	for _, name := range names {
		i := slices.IndexFunc(set.Tools, func(t Tool) bool { return t.Name == name })
		if i < 0 {
			panic(fmt.Sprintf("toolset %s: no tool %s", set.Name, name))
		}
		tools = append(tools, set.Tools[i])
	}
	return tools
}

const filesystemName = "filesystem"

const (
	// imageBudget is the base64 bytes of every image one context holds.
	imageBudget = 491520

	// fullBudgetChange refuses a read before the sidecar's call once the
	// context holds the whole imageBudget.
	fullBudgetChange = "image-budget-full"
)

// read passes the sidecar what is left of imageBudget after the images in
// s.Context and its transcript, both of which survive continue-as-new and a
// new sandbox, and refuses an image that would take them past it.
func read(ctx workflow.Context, s *Session, args *sandboxv1.ReadArgs) (*agentv1.ToolOutput, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return nil, err
	}
	held := s.Transcribed + ImageBytes(s.Context)
	if held >= imageBudget && workflow.GetVersion(ctx, fullBudgetChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"image budget exceeded: this context holds %d of %d base64 bytes of images; read the text with run instead (pdftotext for a PDF)",
			held, imageBudget), "CODE_FAILED_PRECONDITION", nil)
	}
	in := &sandboxv1.ReadInput{Args: args, Cwd: cwd, ImageLimits: imageLimits(s.Provider, s.Model), ImageBudgetLeft: uint32(max(imageBudget-held, 0))}
	r, err := sandboxv1.Read(ctx, in, sandboxv1.NewReadActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	img := r.GetImage()
	if img == nil {
		return &agentv1.ToolOutput{Output: r.GetOutput()}, nil
	}
	if adds := base64.StdEncoding.EncodedLen(len(img.GetData())); held+adds > imageBudget {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf(
			"image budget exceeded: this context holds %d of %d base64 bytes of images and this one adds %d; read the text with run instead (pdftotext for a PDF)",
			held, imageBudget, adds), "CODE_FAILED_PRECONDITION", nil)
	}
	return &agentv1.ToolOutput{Output: r.GetOutput(), Image: &agentv1.Image{
		MediaType: img.GetMediaType(), Width: img.GetWidth(), Height: img.GetHeight(), Data: img.GetData(),
	}}, nil
}

// ImageBytes is the base64 length of every image c holds.
func ImageBytes(c *agentv1.Context) int {
	n := 0
	for _, m := range c.GetMessages() {
		for _, out := range m.GetToolOutputs() {
			if img := out.GetImage(); img != nil {
				n += base64.StdEncoding.EncodedLen(len(img.GetData()))
			}
		}
	}
	return n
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
