//go:build integration

package e2e

import (
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
)

func TestImage_RunsEachTool(t *testing.T) {
	t.Parallel()
	type probe struct{ command, prints string }
	tools := []probe{
		{"bash --version", "GNU bash, version"},
		{"timeout --version", "timeout (GNU coreutils)"},
		{"grep --version", "grep (GNU grep)"},
		{"sed --version", "sed (GNU sed)"},
		{"awk --version", "GNU Awk"},
		{"find --version", "find (GNU findutils)"},
		{"diff --version", "diff (GNU diffutils)"},
		{"ps --version", "procps-ng"},
		{"lsof -v", "lsof version information"},
		{"file --version", "magic file from"},
		{"xxd -v", "xxd 2"},
		{"perl --version", "This is perl 5"},
		{"python3 --version", "Python 3."},
		{"curl --version", "libcurl/"},
		{"jq --version", "jq-1."},
		{"make --version", "GNU Make"},
		{"tar --version", "tar (GNU tar)"},
		{"gzip --version", "gzip 1."},
		{"unzip -v", "Info-ZIP"},
	}
	commands := make([]string, len(tools))
	for i, tool := range tools {
		commands[i] = tool.command
	}

	tests := []struct {
		name string
		run  func(*harness.Scenario, ...harness.Reply) harness.Run
	}{
		{"success - in a container", (*harness.Scenario).Agent},
		{"success - in a microVM", (*harness.Scenario).MicroVM},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			output := tt.run(harness.New(t), harness.Sh(strings.Join(commands, "; ")), harness.Done()).ToolOutputs()[0].GetOutput()
			for _, tool := range tools {
				if !strings.Contains(output, tool.prints) {
					t.Errorf("%s printed no %q", tool.command, tool.prints)
				}
			}
			if t.Failed() {
				t.Logf("the sandbox printed:\n%s", output)
			}
		})
	}
}
