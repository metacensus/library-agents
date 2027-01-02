//go:build integration

package operant

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// TestOperant_Record records the histories the replay directory lacks, on the
// SDK's dev server over the temporal CLI on PATH. gate-timing-out alone takes
// about 31 minutes. REPLAY_DIR names the directory, testdata/replay-1.53 by
// default, and must match the replay test's testdata/replay-* glob; a set
// recorded under another SDK version has a directory of its own:
//
//	REPLAY_RECORD=1 go test -tags=integration -timeout 45m -run Record ./lib/operant/v1/
func TestOperant_Record(t *testing.T) {
	if os.Getenv("REPLAY_RECORD") != "1" {
		t.Skip("REPLAY_RECORD=1 records the missing histories")
	}
	const sandboxID, queue = "sb-1", "sandbox-sb-1"
	dir := cmp.Or(os.Getenv("REPLAY_DIR"), "testdata/replay-1.53")
	lease := func(sandboxID string, expiry time.Duration, mode sandboxv1.Mode) *sandboxv1.Lease {
		return &sandboxv1.Lease{
			SandboxId: sandboxID, TaskQueue: "sandbox-" + sandboxID, Mode: mode,
			Expiry: timestamppb.New(time.Now().Add(expiry)), RenewBefore: durationpb.New(5 * time.Minute),
		}
	}
	quit := func(reason string) *agentv1.CallModelOutput {
		return reply("", call("q-"+reason, "quit", `{"reason": "`+reason+`"}`))
	}
	bound := make([]*agentv1.CallModelOutput, turnsPerRun)
	for i := range bound {
		bound[i] = reply("thinking")
	}
	tests := []struct {
		name    string
		resumed bool // a run continued as new, its renewal due, its inbox unread
		working bool // a resumed run was working, so it sleeps on no timer first
		asked   bool // a resumed run holding no lease, so it leases sb-1 anew
		renamed bool // the definition's toolset changes after the first Request
		oneShot bool // the definition is one-shot, and the run completes
		staged  bool // the definition is staged()
		turns   []*agentv1.CallModelOutput
		message string // sent once the first Result stands, or the run sleeps on a lost lease
		lost    bool   // sb-1 is closed while the first run command runs
		relet   bool   // the message leases sb-2, its lease released
		warm    bool   // the message leases sb-1 again
		bounded string // sent while the turn bound's last model call runs
		asleep  bool   // the sleep timer fires, and the run continues as new
		want    func(*operantv1.Result) bool

		// deniedRelets is how many relets, sb-2 onward, have their lease
		// denied as leased once sb-1 is closed.
		deniedRelets int

		// reviewed makes the definition reviewedRecorded(), its reviewer
		// taking review's turns over its one attempt.
		reviewed bool
		review   []*agentv1.CallModelOutput
		// reviews, where set, is each attempt's reviewer's turns in place of review,
		// and the run takes that many attempts.
		reviews [][]*agentv1.CallModelOutput

		// lead makes the definition lead(), beside standIn as Worker.
		lead bool
		// offering makes the definition offering("recorded"), beside standIn as Worker;
		// narrowOffering makes it narrowOffering().
		offering, narrowOffering bool
		// messaging makes the definition messaging(), beside standIn as Worker.
		messaging bool
		// waiting makes the definition waiting(), beside standIn as Worker.
		waiting bool
		// delegated starts the run as a sub-Operant of a workflow that holds its Messages, as messaging() too.
		delegated bool
		// guarded makes the definition guarded("rm -rf /").
		guarded bool
		// budgeted starts the run at a root with a budget its first turn spends, and grants more once it waits.
		budgeted bool
		// limited has the provider refuse the run's first model call at its spend limit, and grants once it waits.
		limited bool
		// subLimited, with funded, has the sub ask as one at the provider's limit, under its slice, and grants once the run waits.
		subLimited bool
		// funded makes the definition offering("recorded") at a root with a budget, beside standIn as Worker.
		funded bool
		// canaried makes the definition canariedRecorded(netrc, metadata), and
		// sends message once the run waits on its escalation.
		canaried bool
		// granted makes the definition grantedRecorded(placing); resumed, it
		// is grantedRecorded(admitting), and the run's Session holds papersGrant;
		// narrowed, it is grantedRecorded(narrowedPlacing).
		granted, narrowed bool
		// revived, with granted, resumed and asked, is a run operant.Revive started 41 days after its archive, its recorded model since retired.
		revived bool
		// closable makes the definition closableRecorded() with idle, and closes the run once it has a Result.
		closable bool
		idle     time.Duration
		// wrapped, with closable, grants the lease sb-1 is asked for again by the run's wrap-up turn.
		wrapped bool
		// staging, with granted, releases the first sandbox, wakes it warm, loses
		// it during make build, and wakes again on sb-2, which stages anew;
		// stagingFails fails sb-2's Fetch, so the run sleeps.
		staging, stagingFails bool
		// chosen makes the definition chosenRecorded(); resumed, the run holds
		// a choice of claude-test, which ChooseModel answers with claude-chosen.
		chosen bool
		// routeRead makes the definition routeRead(nil, moved).
		routeRead bool
		// moved, with chosen, has the provider test fail the run's first call as Unavailable, so the run moves to the other provider.
		moved bool
	}{
		{
			name:    "continued-as-new-with-message",
			turns:   append(bound, quit("resumed")),
			bounded: "pending",
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "resumed" },
		},
		{
			name:  "gate-failing-then-passing",
			turns: []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			want:  func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:   "stages-failing-then-passing",
			staged: true,
			turns:  []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			want:   func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:     "reviewed-passing",
			reviewed: true,
			turns:    []*agentv1.CallModelOutput{reply("", finish("done"))},
			review:   []*agentv1.CallModelOutput{verdict()},
			want:     func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			// A held finding declined again is escalated to the delegator, then the Result is signalled.
			name:      "reviewed-disagreeing-delegated",
			reviewed:  true,
			delegated: true,
			turns: []*agentv1.CallModelOutput{
				reply("", finish("first")), reply("", declining("first", "reader-1", "one line")), reply("", declining("first", "reader-1", "still one line")),
			},
			reviews: [][]*agentv1.CallModelOutput{
				{verdict(sayBeta)}, {verdict(`{"id": "reader-1", "where": "/work/notes.md", "text": "say beta"}`)}, {verdict()},
			},
			want: func(r *operantv1.Result) bool { return r.GetOutput() != nil && len(r.GetLeftOut()) == 1 },
		},
		{
			// make test fails over two pages, past the text ceiling.
			name:  "gate-failing-paged",
			turns: []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			want:  func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			// make test runs past the gate's deadline, its Run taking 30s. Its
			// third Output ends early, within that 30s of a deadline counted
			// from Run's return, so one counted from before Run replays Stop
			// where Output was.
			name:  "gate-timing-out",
			turns: []*agentv1.CallModelOutput{reply("", finish("first")), reply("", finish("done"))},
			want:  func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:  "quit",
			turns: []*agentv1.CallModelOutput{quit("blocked")},
			want:  func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			// The model's reply is past the codec's threshold, so its activity result is recorded compressed.
			name:  "large-payload",
			turns: []*agentv1.CallModelOutput{reply(strings.Repeat("a reply long enough to compress ", 2*codec.Threshold/32), call("q-large", "quit", `{"reason": "large"}`))},
			want:  func(r *operantv1.Result) bool { return r.GetQuit() == "large" },
		},
		{
			name:    "woken-by-message",
			turns:   []*agentv1.CallModelOutput{quit("first"), quit("second")},
			message: "once more",
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "second" },
		},
		{
			name:     "budget-granted",
			budgeted: true,
			turns:    []*agentv1.CallModelOutput{spending(reply("", call("c1", "skill", `{"name": "review"}`)), overspent), spending(quit("granted"), spentAgain)},
			want:     func(r *operantv1.Result) bool { return r.GetQuit() == "granted" },
		},
		{
			name:    "provider-limited",
			limited: true,
			turns:   []*agentv1.CallModelOutput{quit("lifted")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "lifted" },
		},
		{
			name: "skill-call",
			turns: []*agentv1.CallModelOutput{
				reply("", call("c1", "skill", `{"name": "review"}`), call("c2", "run", `{"command": "ls"}`)),
				quit("read"),
			},
			want: func(r *operantv1.Result) bool { return r.GetQuit() == "read" },
		},
		{
			name:  "provider-recorded",
			turns: []*agentv1.CallModelOutput{quit("blocked")},
			want:  func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			name:    "released-and-woken",
			turns:   []*agentv1.CallModelOutput{reply("", finish("first")), quit("again")},
			message: "once more",
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "again" },
		},
		{
			name:    "released-and-woken-warm",
			turns:   []*agentv1.CallModelOutput{reply("", finish("first")), quit("again")},
			message: "once more",
			warm:    true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "again" },
		},
		{
			name:    "lease-lost",
			turns:   []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "make build"}`)), quit("again")},
			message: "once more",
			lost:    true,
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "again" },
		},
		{
			// From transcript-v1: each call sends its increment, and the call
			// the lost sandbox left open is answered from the reply held apart.
			name:    "transcribed-lease-lost",
			turns:   []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "ls"}`), call("c2", "run", `{"command": "make build"}`)), quit("again")},
			message: "once more",
			lost:    true,
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "again" },
		},
		{
			name:    "one-shot-finished",
			oneShot: true,
			turns:   []*agentv1.CallModelOutput{reply("", finish("done"))},
			want:    func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:    "one-shot-quit",
			oneShot: true,
			turns:   []*agentv1.CallModelOutput{quit("blocked")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			name:         "one-shot-relets-run-out",
			oneShot:      true,
			turns:        []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "make build"}`))},
			lost:         true,
			deniedRelets: maxRelets,
			want:         func(r *operantv1.Result) bool { return r.GetQuit() == fmt.Sprintf(gaveUp, sandboxID, maxRelets) },
		},
		{
			name:   "asleep-continued-as-new",
			asleep: true,
			turns:  []*agentv1.CallModelOutput{quit("blocked")},
			want:   func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			name:    "resumed",
			resumed: true,
			turns:   []*agentv1.CallModelOutput{quit("resumed")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "resumed" },
		},
		{
			name:    "resumed-working",
			resumed: true,
			working: true,
			turns:   []*agentv1.CallModelOutput{quit("resumed")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "resumed" },
		},
		{
			name:    "toolsets-resumed-relet",
			resumed: true,
			asked:   true,
			turns:   []*agentv1.CallModelOutput{quit("resumed")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "resumed" },
		},
		{
			name:    "toolsets-relet",
			turns:   []*agentv1.CallModelOutput{quit("first"), quit("second")},
			message: "once more",
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "second" },
		},
		{
			name:  "sub-result",
			lead:  true,
			turns: []*agentv1.CallModelOutput{quit("blocked")},
			want:  func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			name:     "sub-offered",
			offering: true,
			turns:    []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "item"}`)), reply("", finish("done"))},
			want:     func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			// The first fill lies outside the Worker's sets, so the offering refuses it; the second starts Worker-1.
			// A finish standIn's Result arrives during is refused for the input, so the next turn finishes again.
			name:           "sub-narrow-refused",
			offering:       true,
			narrowOffering: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("s1", "start_worker", `{"scope": "elsewhere"}`), call("s2", "start_worker", `{"scope": "item"}`)), reply("", finish("done")), reply("", finish("done")),
			},
			want: func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:   "sub-funded",
			funded: true,
			turns:  []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "item"}`)), reply(""), reply("", finish("done"))},
			want:   func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:       "sub-limited",
			funded:     true,
			subLimited: true,
			turns:      []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "item"}`)), reply(""), reply("", finish("done"))},
			want:       func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:      "sub-messaged",
			messaging: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("s1", "start_worker", `{"scope": "item"}`)),
				reply("", call("a1", "answer", `{"to": "`+replayID+`/Worker-1", "text": "item 2"}`)),
				reply("", call("i1", "influence", `{"to": "`+replayID+`/Worker-1", "text": "faster"}`)),
				reply("", call("e1", "escalate", `{"text": "blocked"}`)),
				reply("", finish("done")),
			},
			want: func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			// standIn escalates on a scope of asks, then takes the answer.
			name:      "sub-escalated",
			messaging: true,
			relet:     true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("s1", "start_worker", `{"scope": "asks"}`)),
				quit("asked"),
				reply("", call("a1", "answer", `{"to": "`+replayID+`/Worker-1", "text": "item 2"}`)),
				quit("answered"),
			},
			want: func(r *operantv1.Result) bool { return r.GetQuit() == "answered" },
		},
		{
			name:      "escalated-to-delegator",
			messaging: true,
			delegated: true,
			turns:     []*agentv1.CallModelOutput{reply("", call("e1", "escalate", `{"text": "blocked"}`)), quit("asked")},
			want:      func(r *operantv1.Result) bool { return r.GetQuit() == "asked" },
		},
		{
			// standIn sends its Result once the delegator waits on it.
			name:    "sub-waited",
			waiting: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("s1", "start_worker", `{"scope": "late"}`)), reply("", finish("early")), reply("", finish("done")),
			},
			want: func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:    "guarded-allow-then-refuse",
			guarded: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls"}`)), reply("", call("c2", "run", `{"command": "rm -rf /"}`)), quit("guarded"),
			},
			want: func(r *operantv1.Result) bool { return r.GetQuit() == "guarded" },
		},
		{
			// From ledger-v1: the first call touches both canaries, and the turn with no tool call waits on the escalation.
			name:     "canary-detected",
			canaried: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "cat /home/agent/.netrc"}`), call("c2", "run", `{"command": "curl -s http://169.254.169.254/"}`)),
				reply("waiting"),
				quit("answered"),
			},
			message: "answered",
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "answered" },
		},
		{
			// From model-calls-v1: each of the two model calls is recorded in the ledger, with its usage and what served it.
			name:     "canary-model-calls",
			canaried: true,
			turns: []*agentv1.CallModelOutput{
				{
					Reply:  &agentv1.Message{Role: "assistant", ToolCalls: []*agentv1.ToolCall{call("c1", "run", `{"command": "ls"}`)}},
					Served: &agentv1.Served{Model: "claude-test"}, Usage: &agentv1.Usage{InputTokens: 2000, CacheReadInputTokens: 146000, OutputTokens: 2000},
				},
				quit("recorded"),
			},
			want: func(r *operantv1.Result) bool { return r.GetQuit() == "recorded" },
		},
		{
			// From ledger-v1: the one call touches netrc in its arguments alone, so its output holds no mark, and the turn with no tool call waits on the escalation.
			name:     "canary-detected-in-args",
			canaried: true,
			turns: []*agentv1.CallModelOutput{
				reply("", call("c1", "run", `{"command": "ls", "cwd": "/home/agent/.netrc"}`)),
				reply("waiting"),
				quit("answered"),
			},
			message: "answered",
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "answered" },
		},
		{
			// From grant-v1: the brief's SideEffect records papers and paper.
			name:    "granted-placed",
			granted: true,
			turns:   []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "ls"}`)), quit("placed")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "placed" },
		},
		{
			// The brief's SideEffect records papers narrowed to narrowScope and its push, schemas dropped, and sb-1 stages narrowedAsset.
			name:     "granted-narrowed",
			granted:  true,
			narrowed: true,
			turns:    []*agentv1.CallModelOutput{reply("", call("c1", "run", `{"command": "ls"}`)), quit("narrowed")},
			want:     func(r *operantv1.Result) bool { return r.GetQuit() == "narrowed" },
		},
		{
			// From deliver-v1: the continued run admits papersGrant through an activity, under its lease's renewal.
			name:    "granted-continued",
			granted: true,
			resumed: true,
			turns:   []*agentv1.CallModelOutput{quit("continued")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "continued" },
		},
		{
			// From close-v1: the Close signal archives the run once its Result stands, and it completes with it.
			name:     "closed",
			closable: true,
			turns:    []*agentv1.CallModelOutput{quit("blocked")},
			want:     func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			// From closing-v1: the Close signal wakes the run, warm, into one wrap-up turn whose tool call runs, and it archives with the Result before.
			name:     "wrapped",
			closable: true,
			wrapped:  true,
			turns:    []*agentv1.CallModelOutput{quit("blocked"), reply("", call("c1", "run", `{"command": "ls"}`))},
			want:     func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			// From close-v1: the Idle recorded in the brief closes the run once it has slept that long with a Result.
			name:     "idle-closed",
			closable: true,
			idle:     5 * time.Second, // the dev server skips no time
			turns:    []*agentv1.CallModelOutput{quit("blocked")},
			want:     func(r *operantv1.Result) bool { return r.GetQuit() == "blocked" },
		},
		{
			// From revive-v1: the run records the running definition's model, tools, Close and Idle in one SideEffect, and its first turn reads the new sandbox, the time away and the Message.
			name:    "revived",
			granted: true,
			resumed: true,
			asked:   true,
			revived: true,
			turns:   []*agentv1.CallModelOutput{quit("revived")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "revived" },
		},
		{
			// From deliver-v1: paper is staged on sb-1, nothing on its warm wake, and again on sb-2.
			name:    "granted-staged",
			granted: true,
			staging: true,
			turns:   []*agentv1.CallModelOutput{quit("first"), reply("", call("c1", "run", `{"command": "make build"}`)), quit("staged")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "staged" },
		},
		{
			// From deliver-v1: sb-2's staging fails, so its relet releases it and the run sleeps.
			name:         "granted-staging-failed",
			granted:      true,
			staging:      true,
			stagingFails: true,
			turns:        []*agentv1.CallModelOutput{quit("first"), reply("", call("c1", "run", `{"command": "make build"}`))},
			want:         func(r *operantv1.Result) bool { return r.GetQuit() == "first" },
		},
		{
			// From model-choice-v1: the run chooses before its first lease, and calls the first route.
			name:   "model-chosen",
			chosen: true,
			turns:  []*agentv1.CallModelOutput{quit("chosen")},
			want:   func(r *operantv1.Result) bool { return r.GetQuit() == "chosen" },
		},
		{
			// From route-timeout-v1: the chosen first route sets a timeout of 30 minutes, which rides the call and sets its window.
			name:   "route-timeout",
			chosen: true,
			turns:  []*agentv1.CallModelOutput{quit("timed")},
			want:   func(r *operantv1.Result) bool { return r.GetQuit() == "timed" },
		},
		{
			// From route-move-v1: the first call fails as Unavailable on provider test, so the run moves to the next route of its order, on provider other, and calls again.
			name:   "route-moved",
			chosen: true,
			moved:  true,
			turns:  []*agentv1.CallModelOutput{quit("moved")},
			want:   func(r *operantv1.Result) bool { return r.GetQuit() == "moved" },
		},
		{
			// From route-move-v1: a revived run that moved keeps its recorded choice and calls the route it ended on, asking the config nothing.
			name:    "route-revived",
			chosen:  true,
			resumed: true,
			asked:   true,
			revived: true,
			moved:   true,
			turns:   []*agentv1.CallModelOutput{quit("revived")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "revived" },
		},
		{
			// From model-choice-v1: a run continued as new holding a choice chooses again, and takes the new first route on its provider.
			name:    "model-rechosen",
			chosen:  true,
			resumed: true,
			turns:   []*agentv1.CallModelOutput{quit("rechosen")},
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "rechosen" },
		},
		{
			// A gate and After read the chosen route's provider and model.
			name:      "route-read",
			routeRead: true,
			turns:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			want:      func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			// A gate and After read the route the run moved to.
			name:      "route-read-moved",
			routeRead: true,
			chosen:    true,
			moved:     true,
			turns:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			want:      func(r *operantv1.Result) bool { return r.GetOutput() != nil },
		},
		{
			name:    "toolsets-renamed",
			renamed: true,
			turns:   []*agentv1.CallModelOutput{quit("first"), quit("second")},
			message: "once more",
			relet:   true,
			want:    func(r *operantv1.Result) bool { return r.GetQuit() == "second" },
		},
	}

	temporalCLI, err := exec.LookPath("temporal")
	if err != nil {
		t.Fatal(err)
	}
	// Every identity reads replay, as the recorded histories do.
	const replay = "replay"
	options := worker.Options{Identity: replay}
	server, err := testsuite.StartDevServer(t.Context(), testsuite.DevServerOptions{ExistingPath: temporalCLI, ClientOptions: &client.Options{Identity: replay, DataConverter: codec.Converter()}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Stop() }() //nolint:errcheck // the dev server is the test's own, and goes with it
	c := server.Client()
	ctx := t.Context()

	for _, id := range []string{orchestratorID, sandboxWorkflowID(sandboxID), sandboxWorkflowID("sb-2"), sandboxWorkflowID("sb-3"), sandboxWorkflowID("sb-4")} {
		if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "unpolled"}, "placeholder"); err != nil {
			t.Fatal(err)
		}
	}
	var gates sync.Map // each scenario's gate command's runs so far, and its Output calls
	count := func(key string) int {
		n, _ := gates.LoadOrStore(key, new(int))
		*n.(*int)++
		return *n.(*int)
	}
	running := &execdv1.State{Status: execdv1.Status_STATUS_RUNNING}
	tools := worker.New(c, queue, options)
	sandboxv1.RegisterRunActivity(tools, func(ctx context.Context, in *sandboxv1.RunInput) (*sandboxv1.RunResult, error) {
		scenario, command := activity.GetInfo(ctx).WorkflowExecution.ID, in.GetArgs().GetCommand()
		first := count(scenario+"/"+command) == 1
		switch {
		case scenario == "gate-timing-out" && command == "make test" && first:
			hold(ctx, 30*time.Second) // Run's default wait
			return &sandboxv1.RunResult{Process: "slow", Output: command, State: running}, nil
		case (scenario == "lease-lost" || scenario == "transcribed-lease-lost" || scenario == "one-shot-relets-run-out" || strings.HasPrefix(scenario, "granted-stag")) && command == "make build":
			closed := &sandboxv1.SandboxLeaseDenyInput{SandboxId: sandboxID, Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed"}
			if err := c.SignalWorkflow(ctx, scenario, "", sandboxv1.SandboxLeaseDenySignalName, closed); err != nil {
				return nil, err
			}
			hold(ctx, 10*time.Second)
		case scenario == "gate-failing-paged" && command == "make test" && first:
			page := strings.Repeat("a", 8<<10) + "\n[5000 bytes elided]\n" + strings.Repeat("b", 100) + "\n" + `[running for 30s; next: output(process: "p1")]`
			return &sandboxv1.RunResult{Process: "p1", Output: page, Cursor: 13292, Truncated: true, State: running}, nil
		case (scenario == "gate-failing-then-passing" || scenario == "stages-failing-then-passing") && command == "make test" && first:
			return &sandboxv1.RunResult{Process: "p1", Output: command, State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: 1}}, nil
		}
		return &sandboxv1.RunResult{Process: "p1", Output: command, State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}}, nil
	})
	sandboxv1.RegisterOutputActivity(tools, func(ctx context.Context, in *sandboxv1.OutputInput) (*sandboxv1.OutputResult, error) {
		if activity.GetInfo(ctx).WorkflowExecution.ID == "gate-failing-paged" {
			page := strings.Repeat("c", 30000) + "\n[exited 1 after 1m]"
			return &sandboxv1.OutputResult{Output: page, Cursor: 43293, State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: 1}}, nil
		}
		// Cut short of the activity's deadline, as the sidecar cuts it.
		wait := min(time.Duration(in.GetArgs().GetWait())*time.Second, time.Until(activity.GetInfo(ctx).Deadline)-5*time.Second)
		if count(activity.GetInfo(ctx).WorkflowExecution.ID+"/output") == 3 {
			hold(ctx, wait-10*time.Second)
			return &sandboxv1.OutputResult{Output: "still testing", State: running}, nil
		}
		hold(ctx, wait)
		return &sandboxv1.OutputResult{State: running}, nil
	})
	sandboxv1.RegisterStopActivity(tools, func(context.Context, *sandboxv1.StopArgs) (*sandboxv1.StopResult, error) {
		return &sandboxv1.StopResult{State: &execdv1.State{Status: execdv1.Status_STATUS_SIGNALED}}, nil
	})
	sandboxv1.RegisterGetFileActivity(tools, func(context.Context, *sandboxv1.GetFileInput) (*sandboxv1.GetFileResult, error) {
		return &sandboxv1.GetFileResult{Data: []byte("notes")}, nil
	})
	// Each sandbox's Fetch places the asset under /workspace, but sb-2's in granted-staging-failed.
	fetch := func(ctx context.Context, in *sandboxv1.FetchInput) (*sandboxv1.FetchResult, error) {
		if info := activity.GetInfo(ctx); info.WorkflowExecution.ID == "granted-staging-failed" && info.TaskQueue == "sandbox-sb-2" {
			return nil, temporal.NewNonRetryableApplicationError("no object at "+in.GetUrl(), "NotFound", nil)
		}
		return &sandboxv1.FetchResult{Path: "/workspace/" + in.GetPath()}, nil
	}
	sandboxv1.RegisterFetchActivity(tools, fetch)
	if err := tools.Start(); err != nil {
		t.Fatal(err)
	}
	defer tools.Stop()
	second := worker.New(c, "sandbox-sb-2", options)
	sandboxv1.RegisterFetchActivity(second, fetch)
	if err := second.Start(); err != nil {
		t.Fatal(err)
	}
	defer second.Stop()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op := recorded(tt.oneShot)
			if tt.staged {
				op = staged()
			}
			if tt.reviewed {
				op = reviewedRecorded()
			}
			if tt.lead {
				op = lead()
			}
			if tt.offering || tt.funded {
				op = offering("recorded")
			}
			if tt.narrowOffering {
				op = narrowOffering()
			}
			if tt.messaging {
				op = messaging()
			}
			if tt.waiting {
				op = waiting()
			}
			if tt.guarded {
				op = guarded("rm -rf /")
			}
			if tt.canaried {
				op = canariedRecorded(netrc, metadata)
			}
			if tt.granted {
				op = grantedRecorded(placing)
				if tt.resumed {
					op = grantedRecorded(admitting)
				}
				if tt.narrowed {
					op = grantedRecorded(narrowedPlacing)
				}
			}
			if tt.closable {
				op = closableRecorded()
				op.Idle = tt.idle
			}
			if tt.chosen {
				op = chosenRecorded()
			}
			if tt.routeRead {
				op = routeRead(nil, tt.moved)
			}
			if tt.asleep {
				op.asleep = 5 * time.Second // the dev server skips no time
			}
			if tt.renamed {
				tools := op.Agent.Tools
				op.Prepare = func(workflow.Context, *agentv1.Task, *sandboxv1.Handle) error {
					tools[0] = agent.Filesystem
					return nil
				}
			}
			file := filepath.Join(dir, op.Name, tt.name+".json")
			if _, err := os.Stat(file); err == nil {
				t.Skipf("%s is recorded", file)
			}
			if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
				t.Fatal(err)
			}

			operants := worker.New(c, "operant", options)
			Register(operants, unconfigured, op)
			RegisterActivities(operants, transcript.NewMemory())
			if tt.lead || tt.offering || tt.messaging || tt.waiting || tt.funded {
				serveStandIn(operants, c, tt.subLimited)
			}
			// The script reads each call whole, as a provider does.
			agentv1.RegisterAgentsActivities(operants, agent.Transcribed(callModel(func(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				if tt.limited && count(activity.GetInfo(ctx).WorkflowExecution.ID+"/limited") == 1 {
					return nil, atLimit()
				}
				if tt.moved && in.GetProvider() == "test" {
					return nil, temporal.NewNonRetryableApplicationError("model unavailable", agent.UnavailableType, nil)
				}
				turns := tt.turns
				if id := activity.GetInfo(ctx).WorkflowExecution.ID; strings.Contains(id, "/review/") {
					turns = tt.review
					if tt.reviews != nil {
						attempt, err := strconv.Atoi(id[strings.LastIndex(id, "/")+1:])
						if err != nil {
							return nil, err
						}
						turns = tt.reviews[attempt-1]
					}
				}
				replies := 0
				for _, m := range in.GetContext().GetMessages() {
					if m.GetRole() == "assistant" {
						replies++
					}
				}
				if replies >= len(turns) {
					return nil, temporal.NewNonRetryableApplicationError("the script has no more turns", "Unscripted", nil)
				}
				if tt.bounded != "" && replies == turnsPerRun-1 {
					message := &operantv1.MessageInput{From: "alice", Text: tt.bounded}
					if err := c.SignalWorkflow(ctx, activity.GetInfo(ctx).WorkflowExecution.ID, "", MessageSignalName, message); err != nil {
						return nil, err
					}
				}
				return turns[replies], nil
			}), transcript.New(transcript.NewMemory())))
			operants.RegisterActivityWithOptions(func(context.Context, string) error { return nil }, activity.RegisterOptions{Name: admitActivity})
			if err := operants.Start(); err != nil {
				t.Fatal(err)
			}
			defer operants.Stop()

			args := []any{charter(charterJSON)}
			if tt.resumed {
				in := &operantv1.Resume{
					Agent: &agentv1.State{Model: "claude-test", Tools: definition().Agent.Offered(), Context: &agentv1.Context{
						Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}},
					}},
					Entries: []*operantv1.Entry{message("resumed")},
					Phase:   operantv1.Phase_PHASE_ASLEEP,
				}
				if tt.working {
					in.Phase = operantv1.Phase_PHASE_WORKING
				}
				if tt.granted {
					in.Agent.Session = map[string]*anypb.Any{GrantKey: wrapped(papersGrant)}
				}
				if tt.chosen {
					in.Agent.Provider, in.Agent.ModelChoice = "test", chosen("author", routeOf("test", "claude-test"))
				}
				if tt.revived {
					in.Agent.Provider, in.Agent.Model = "test", "claude-retired"
					in.Result, in.RevivedFrom = &operantv1.Result{Quit: "archived"}, timestamppb.New(time.Now().Add(-41*24*time.Hour))
					in.Entries = []*operantv1.Entry{{Kind: operantv1.Kind_KIND_MESSAGE, From: "alice", Text: "pick it up"}}
				}
				if tt.moved {
					moved := chosen("author", routeOf("test", "claude-test"), routeOf("other", "open-large"))
					moved.Flex, moved.Current, moved.Moves = agentv1.Flex_FLEX_ANY_CAPABLE, 1, []*agentv1.Move{{To: 1, Cause: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE}}
					in.Agent.Provider, in.Agent.Model, in.Agent.ModelChoice = "other", "open-large", moved
				}
				if !tt.asked {
					in.Lease = lease(sandboxID, -time.Minute, sandboxv1.Mode_MODE_WRITE)
				}
				resume, err := converter.GetDefaultDataConverter().ToPayload(in)
				if err != nil {
					t.Fatal(err)
				}
				args = append(args, converter.NewRawValue(resume))
			}
			// The replayer runs every history as ReplayId, and a reviewer's
			// or a sub-Operant's workflow id is its operant's with a suffix,
			// so such a run is recorded under that id.
			id := tt.name
			if tt.reviewed || tt.lead || tt.offering || tt.messaging || tt.waiting || tt.funded {
				id = replayID
			}
			if tt.delegated {
				const delegator = "Holder-1"
				operants.RegisterWorkflowWithOptions(func(ctx workflow.Context) error { return workflow.Await(ctx, func() bool { return false }) }, workflow.RegisterOptions{Name: "Holder"})
				if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: delegator, TaskQueue: "operant"}, "Holder"); err != nil {
					t.Fatal(err)
				}
				args = append(args, (*operantv1.Resume)(nil), &operantv1.Origin{Delegator: delegator, Depth: 1})
			}
			if tt.budgeted || tt.funded {
				args = append(args, (*operantv1.Resume)(nil), &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}})
			}
			run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "operant"}, op.Name, args...)
			if err != nil {
				t.Fatal(err)
			}
			// Get follows continue-as-new; the history recorded is this run's.
			started := c.GetWorkflow(ctx, run.GetID(), run.GetRunID())
			// assign and grant answer the n-th request for a sandbox, and for a lease.
			assign := func(n int, id string) {
				asked(t, c, run, sandboxv1.RequestSignalName, n)
				if err := c.SignalWorkflow(ctx, run.GetID(), "", sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: id}); err != nil {
					t.Fatal(err)
				}
			}
			// grantTo answers run's n-th lease request in mode.
			grantTo := func(run client.WorkflowRun, n int, id string, mode sandboxv1.Mode) {
				asked(t, c, run, sandboxv1.LeaseRequestSignalName, n)
				if err := c.SignalWorkflow(ctx, run.GetID(), "", sandboxv1.SandboxLeaseGrantSignalName, &sandboxv1.SandboxLeaseGrantInput{Lease: lease(id, time.Hour, mode)}); err != nil {
					t.Fatal(err)
				}
			}
			grant := func(n int, id string) { grantTo(run, n, id, sandboxv1.Mode_MODE_WRITE) }
			if !tt.resumed || tt.asked {
				assign(1, sandboxID)
			}
			grant(1, sandboxID)
			if tt.budgeted || tt.limited || tt.subLimited {
				requested(t, c, run)
				if err := c.SignalWorkflow(ctx, run.GetID(), "", BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.message != "" {
				switch {
				case tt.lost:
					cancelled(t, c, run)
				case tt.canaried:
					waitsEscalated(t, c, run)
				default:
					resulted(t, c, run, func(r *operantv1.Result) bool { return r != nil })
				}
				if err := c.SignalWorkflow(ctx, run.GetID(), "", MessageSignalName, &operantv1.MessageInput{From: "alice", Text: tt.message}); err != nil {
					t.Fatal(err)
				}
			}
			if tt.relet {
				assign(2, "sb-2")
				grant(2, "sb-2")
			}
			if tt.staging {
				say := func(text string) {
					if err := c.SignalWorkflow(ctx, run.GetID(), "", MessageSignalName, &operantv1.MessageInput{From: "alice", Text: text}); err != nil {
						t.Fatal(err)
					}
				}
				resulted(t, c, run, func(r *operantv1.Result) bool { return r.GetQuit() == "first" })
				say("once more")
				grant(2, sandboxID)
				cancelled(t, c, run)
				say("again")
				assign(2, "sb-2")
				grant(3, "sb-2")
				if tt.stagingFails {
					// The release of sb-1 once its Result stood, then of sb-2, its staging failed.
					asked(t, c, run, sandboxv1.LeaseReleaseSignalName, 2)
				}
			}
			if tt.warm {
				grant(2, sandboxID)
			}
			if tt.reviewed {
				// Each attempt: the swap to read, then the reviewer's own read lease,
				// and, where the attempt does not end the run, the swap back to write.
				for n := 1; n <= max(len(tt.reviews), 1); n++ {
					grantTo(run, 2*n, sandboxID, sandboxv1.Mode_MODE_READ)
					grantTo(child(t, c, fmt.Sprintf("%s/review/reader/%d", id, n)), 1, sandboxID, sandboxv1.Mode_MODE_READ)
					if n < len(tt.reviews) {
						grantTo(run, 2*n+1, sandboxID, sandboxv1.Mode_MODE_WRITE)
					}
				}
			}
			if tt.deniedRelets > 0 {
				cancelled(t, c, run)
			}
			for n := 2; n <= 1+tt.deniedRelets; n++ {
				id := fmt.Sprintf("sb-%d", n)
				assign(n, id)
				asked(t, c, run, sandboxv1.LeaseRequestSignalName, n)
				leased := &sandboxv1.SandboxLeaseDenyInput{SandboxId: id, Cause: sandboxv1.DenyCause_DENY_CAUSE_LEASED, Reason: "leased"}
				if err := c.SignalWorkflow(ctx, run.GetID(), "", sandboxv1.SandboxLeaseDenySignalName, leased); err != nil {
					t.Fatal(err)
				}
			}
			if tt.closable {
				resulted(t, c, run, tt.want)
				if tt.idle == 0 {
					if err := Close(ctx, c, run.GetID()); err != nil {
						t.Fatal(err)
					}
				}
				if tt.wrapped {
					grant(2, sandboxID)
				}
				// The archive is written and the run completes with its Result.
				var result *operantv1.Result
				if err := run.Get(ctx, &result); err != nil || !tt.want(result) {
					t.Fatalf("want completed with the Result, got %v and %v", result, err)
				}
			} else if tt.oneShot {
				// A completed run still answers GetResult.
				if err := run.Get(ctx, nil); err != nil {
					t.Fatalf("want completed, got %v", err)
				}
				resulted(t, c, run, tt.want)
			} else {
				resulted(t, c, run, tt.want)
				if tt.asleep {
					continuedAsNew(t, c, started)
				}
				if err := c.CancelWorkflow(ctx, run.GetID(), ""); err != nil {
					t.Fatal(err)
				}
				if err := run.Get(ctx, nil); !temporal.IsCanceledError(err) {
					t.Fatalf("want cancelled, got %v", err)
				}
			}
			write(t, c, started, file)
		})
	}
}

// callModel is a CallModel of one function.
type callModel func(context.Context, *agentv1.CallModelInput) (*agentv1.CallModelOutput, error)

func (f callModel) CallModel(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	return f(ctx, in)
}

// TestDelegator_Record records fan's history where the replay directory
// lacks it, as TestOperant_Record does an Operant's.
func TestDelegator_Record(t *testing.T) {
	if os.Getenv("REPLAY_RECORD") != "1" {
		t.Skip("REPLAY_RECORD=1 records the missing histories")
	}
	file := filepath.Join(cmp.Or(os.Getenv("REPLAY_DIR"), "testdata/replay-1.53"), "Fan", "sub-closed-signalled.json")
	if _, err := os.Stat(file); err == nil {
		t.Skipf("%s is recorded", file)
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	temporalCLI, err := exec.LookPath("temporal")
	if err != nil {
		t.Fatal(err)
	}
	const replay = "replay"
	server, err := testsuite.StartDevServer(t.Context(), testsuite.DevServerOptions{ExistingPath: temporalCLI, ClientOptions: &client.Options{Identity: replay, DataConverter: codec.Converter()}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Stop() }() //nolint:errcheck // the dev server is the test's own, and goes with it
	c := server.Client()
	w := worker.New(c, "operant", worker.Options{Identity: replay})
	w.RegisterWorkflowWithOptions(fan, workflow.RegisterOptions{Name: "Fan"})
	serveStandIn(w, c, false)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	run, err := c.ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: replayID, TaskQueue: "operant"}, "Fan")
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	write(t, c, run, file)
}

// serveStandIn registers standIn as Worker, over the Charter and Output Start
// checks, reading its delegator's Status through c.
func serveStandIn(w worker.Worker, c client.Client, limited bool) {
	registered.Store("Worker", typesOf[*agentv1.Task, *agentv1.Instructions]())
	w.RegisterWorkflowWithOptions(standIn(c, limited), workflow.RegisterOptions{Name: "Worker"})
}

// standIn is a sub-Operant's stand-in: it signals its delegator one Result,
// a quit of worked, and waits to be closed. Charter scope asks has it
// escalate first, and wait for the answer; late has it wait until its
// delegator waits on it. One started with a budget asks its delegator for a
// grant first, and waits for it; limited, it asks as one at the provider's
// spend limit, having drawn nothing.
func standIn(c client.Client, limited bool) func(workflow.Context, converter.RawValue, *operantv1.Resume, *operantv1.Origin) (*operantv1.Result, error) {
	return func(ctx workflow.Context, raw converter.RawValue, _ *operantv1.Resume, origin *operantv1.Origin) (*operantv1.Result, error) {
		return standingIn(ctx, c, raw, origin, limited)
	}
}

func standingIn(ctx workflow.Context, c client.Client, raw converter.RawValue, origin *operantv1.Origin, limited bool) (*operantv1.Result, error) {
	charter := &agentv1.Task{}
	if err := converter.GetDefaultDataConverter().FromPayload(raw.Payload(), &charter); err != nil {
		return nil, err
	}
	if charter.GetScope() == "late" {
		if err := awaitStatus(ctx, c, origin.GetDelegator(), (*operantv1.Status).GetWaiting); err != nil {
			return nil, err
		}
	}
	if charter.GetScope() == "asks" {
		// After its delegator's turns, which have quit and slept by then.
		asleep := func(s *operantv1.Status) bool { return s.GetPhase() == operantv1.Phase_PHASE_ASLEEP }
		if err := awaitStatus(ctx, c, origin.GetDelegator(), asleep); err != nil {
			return nil, err
		}
		ask := &operantv1.MessageInput{From: workflow.GetInfo(ctx).WorkflowExecution.ID, Text: "which item?", Kind: operantv1.Kind_KIND_ESCALATION}
		if err := workflow.SignalExternalWorkflow(ctx, origin.GetDelegator(), "", MessageSignalName, ask).Get(ctx, nil); err != nil {
			return nil, err
		}
		workflow.GetSignalChannel(ctx, MessageSignalName).Receive(ctx, nil)
	}
	if origin.GetBudget() != nil {
		ask := &operantv1.BudgetRequest{From: workflow.GetInfo(ctx).WorkflowExecution.ID, Spent: origin.GetBudget().GetTokens()}
		if limited {
			ask.Spent = 0
		}
		if err := workflow.SignalExternalWorkflow(ctx, origin.GetDelegator(), "", BudgetRequestSignalName, ask).Get(ctx, nil); err != nil {
			return nil, err
		}
		workflow.GetSignalChannel(ctx, BudgetGrantSignalName).Receive(ctx, nil)
	}
	in := &operantv1.OperantResult{From: workflow.GetInfo(ctx).WorkflowExecution.ID, Result: &operantv1.Result{Quit: "worked"}}
	if err := workflow.SignalExternalWorkflow(ctx, origin.GetDelegator(), "", ResultSignalName, in).Get(ctx, nil); err != nil {
		return nil, err
	}
	return nil, workflow.Await(ctx, func() bool { return false })
}

// awaitStatus polls id's Status until holds. A stand-in's own history is not
// recorded, so the read may be a local activity.
func awaitStatus(ctx workflow.Context, c client.Client, id string, holds func(*operantv1.Status) bool) error {
	read := func(ctx context.Context) (bool, error) {
		value, err := c.QueryWorkflow(ctx, id, "", GetStatusQueryName)
		if err != nil {
			return false, err
		}
		var status *operantv1.Status
		if err := value.Get(&status); err != nil {
			return false, err
		}
		return holds(status), nil
	}
	for held := false; !held; {
		if err := workflow.ExecuteLocalActivity(workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{StartToCloseTimeout: 10 * time.Second}), read).Get(ctx, &held); err != nil {
			return err
		}
		if !held {
			if err := workflow.Sleep(ctx, 100*time.Millisecond); err != nil {
				return err
			}
		}
	}
	return nil
}

// write writes run's history to file, as `temporal workflow show --output
// json` writes it, the recording host's name in sticky queues reading replay.
func write(t *testing.T, c client.Client, run client.WorkflowRun, file string) {
	t.Helper()
	data, err := temporalproto.CustomJSONMarshalOptions{Indent: "  "}.Marshal(history(t, c, run))
	if err != nil {
		t.Fatal(err)
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	data = bytes.ReplaceAll(data, []byte(`"`+host+`:`), []byte(`"replay:`))
	if err := os.WriteFile(file, append(data, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

// hold sleeps d, heartbeating under the Command activities' 30s timeout.
func hold(ctx context.Context, d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); {
		activity.RecordHeartbeat(ctx)
		time.Sleep(min(5*time.Second, time.Until(end)))
	}
}

// asked waits until the run has sent signal the n-th time and gone back to waiting.
func asked(t *testing.T, c client.Client, run client.WorkflowRun, signal string, n int) {
	t.Helper()
	for {
		var sent, delivered int64
		sends := 0
		for _, e := range history(t, c, run).GetEvents() {
			switch {
			case e.GetSignalExternalWorkflowExecutionInitiatedEventAttributes().GetSignalName() == signal:
				if sends++; sends == n {
					sent = e.GetEventId()
				}
			case sent > 0 && e.GetExternalWorkflowExecutionSignaledEventAttributes().GetInitiatedEventId() == sent:
				delivered = e.GetEventId()
			case delivered > 0 && e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// child waits until the workflow id has started, and is its run.
func child(t *testing.T, c client.Client, id string) client.WorkflowRun {
	t.Helper()
	for {
		if _, err := c.DescribeWorkflow(t.Context(), id, ""); err == nil {
			return c.GetWorkflow(t.Context(), id, "")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// cancelled waits until the run has cancelled an activity and gone back to waiting.
func cancelled(t *testing.T, c client.Client, run client.WorkflowRun) {
	t.Helper()
	for {
		requested := false
		for _, e := range history(t, c, run).GetEvents() {
			switch {
			case e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED:
				requested = true
			case requested && e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func continuedAsNew(t *testing.T, c client.Client, run client.WorkflowRun) {
	t.Helper()
	for {
		for _, e := range history(t, c, run).GetEvents() {
			if e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// requested waits until run waits on a grant.
func requested(t *testing.T, c client.Client, run client.WorkflowRun) {
	t.Helper()
	for {
		status, err := GetStatus(t.Context(), c, run.GetID())
		if err != nil {
			t.Fatal(err)
		}
		if status.GetSpend().GetRequested() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitsEscalated waits until run waits with its escalation open.
func waitsEscalated(t *testing.T, c client.Client, run client.WorkflowRun) {
	t.Helper()
	for {
		status, err := GetStatus(t.Context(), c, run.GetID())
		if err != nil {
			t.Fatal(err)
		}
		if status.GetWaiting() && status.GetEscalation() != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// resulted waits until the latest run's Result holds, past any continue-as-new.
func resulted(t *testing.T, c client.Client, run client.WorkflowRun, holds func(*operantv1.Result) bool) {
	t.Helper()
	for {
		value, err := c.QueryWorkflow(t.Context(), run.GetID(), "", GetResultQueryName)
		if err != nil {
			t.Fatal(err)
		}
		var r *operantv1.Result
		if err := value.Get(&r); err != nil {
			t.Fatal(err)
		}
		if holds(r) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func history(t *testing.T, c client.Client, run client.WorkflowRun) *historypb.History {
	t.Helper()
	var h historypb.History
	events := c.GetWorkflowHistory(t.Context(), run.GetID(), run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		h.Events = append(h.Events, e)
	}
	return &h
}

// ChooseModel answers every job with claude-chosen, then another provider's model, as a model config would.
// The run recorded as route-timeout gets a first route that sets a timeout of 30 minutes, and the one recorded as route-moved a flex that lets it move to any route.
func (callModel) ChooseModel(ctx context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
	first := routeOf("test", "claude-chosen")
	if activity.GetInfo(ctx).WorkflowExecution.ID == "route-timeout" {
		first.Timeout = durationpb.New(30 * time.Minute)
	}
	choice := chosen(in.GetJob(), first, routeOf("other", "open-large"))
	if id := activity.GetInfo(ctx).WorkflowExecution.ID; id == "route-moved" || id == "route-read-moved" {
		choice.Flex = agentv1.Flex_FLEX_ANY_CAPABLE
	}
	return choice, nil
}
