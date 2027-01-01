// Command operant starts an Operant from a Charter file, messages it, reads
// its Result, its guard Verdicts, its ledger and its grant, prints the tree of it and its
// sub-Operants, closes it, and starts a closed one again from its archive. The Charter goes as the file's JSON, which the
// Operant's workflow decodes strictly. It reaches TEMPORAL_ADDRESS in
// TEMPORAL_NAMESPACE, by default localhost:7233 and namespace default. The
// transcript command reads the store the worker writes, named by
// TRANSCRIPT_ENDPOINT, TRANSCRIPT_BUCKET and TRANSCRIPT_REGION, with the
// ambient credentials; so do the ledger and transcript commands for an
// Operant that Temporal no longer holds, from its latest archive record, which
// revive starts it again from.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/user"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/metacensus/library-api/go/kit/propagate"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// taskQueue is the operant worker's (twf/deploy).
const taskQueue = "operant"

var errUsage = errors.New("usage: operant start <Name> <charter.json> [-id ID] [-budget TOKENS] | operant send <ID> <text> (answers an escalation) | operant result <ID> | operant verdicts <ID> | operant ledger <ID> | operant grant <ID> (the recorded grant) | operant grant <ID> <TOKENS> (raises its budget) | operant transcript <ID> | operant tree <ID> [-json] | operant close <ID> | operant revive <ID> <text>")

// errZeroBudget refuses -budget 0, which would start the root unlimited.
var errZeroBudget = errors.New("-budget must be at least 1; leave the flag off for unlimited")

func main() {
	c, err := client.NewLazyClient(clientOptions(os.Stderr))
	if err != nil {
		exit(err)
	}
	from := "unknown"
	if me, err := user.Current(); err == nil {
		from = me.Username
	}
	err = run(context.Background(), c, from, openStore, os.Args[1:], os.Stdout)
	c.Close()
	if err != nil {
		exit(err)
	}
}

// exit tells the person at the terminal what failed, and exits 1.
func exit(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

// clientOptions logs the client's warnings and errors to w: the SDK's default
// logger writes every level to stdout, which would mix its lines into the ID
// that start prints.
func clientOptions(w io.Writer) client.Options {
	return client.Options{
		HostPort:           cmp.Or(os.Getenv("TEMPORAL_ADDRESS"), "localhost:7233"),
		Namespace:          cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "default"),
		DataConverter:      codec.Converter(),
		ContextPropagators: []workflow.ContextPropagator{propagate.RequestID()},
		Logger:             temporallog.NewStructuredLogger(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn}))),
	}
}

// openStore opens the transcript store as the worker's TRANSCRIPT_* env names it.
func openStore() (transcript.Store, error) {
	c, err := config.TranscriptFromEnv()
	if err != nil {
		return nil, err
	}
	return s3store.New(s3store.Config{Endpoint: c.Endpoint, Bucket: c.Bucket, Region: c.Region})
}

func run(ctx context.Context, c client.Client, from string, open func() (transcript.Store, error), args []string, out io.Writer) error {
	switch {
	case len(args) >= 3 && args[0] == "start":
		flags := flag.NewFlagSet("start", flag.ContinueOnError)
		id := flags.String("id", "", "workflow ID; <Name>-<YYYYMMDD-HHMMSS> when unset")
		budget := flags.Uint64("budget", 0, "the root's budget in tokens; unlimited when unset")
		err := flags.Parse(args[3:])
		if err != nil {
			return err
		}
		if flags.NArg() > 0 {
			return errUsage
		}
		flags.Visit(func(f *flag.Flag) {
			if f.Name == "budget" && *budget == 0 {
				err = errZeroBudget
			}
		})
		if err != nil {
			return err
		}
		return start(ctx, c, args[1], args[2], *id, *budget, out)
	case len(args) == 3 && args[0] == "send" && args[2] != "":
		return send(ctx, c, args[1], from, args[2])
	case len(args) == 2 && args[0] == "result":
		return result(ctx, c, args[1], out)
	case len(args) == 2 && args[0] == "verdicts":
		return query(ctx, c, args[1], operant.GetVerdictsQueryName, out)
	case len(args) == 2 && args[0] == "ledger":
		return ledger(ctx, c, open, args[1], out)
	case len(args) == 3 && args[0] == "grant":
		tokens, err := strconv.ParseUint(args[2], 10, 64)
		if err != nil {
			return fmt.Errorf("grant: TOKENS must be a count: %w", err)
		}
		return noRunning(args[1], c.SignalWorkflow(ctx, args[1], "", operant.BudgetGrantSignalName, &operantv1.BudgetGrant{From: from, Tokens: tokens}))
	case len(args) == 2 && args[0] == "grant":
		return query(ctx, c, args[1], operant.GetGrantQueryName, out)
	case len(args) == 2 && args[0] == "transcript":
		return printTranscript(ctx, c, open, args[1], out)
	case len(args) >= 2 && args[0] == "tree":
		flags := flag.NewFlagSet("tree", flag.ContinueOnError)
		asJSON := flags.Bool("json", false, "print nested JSON")
		// Parse stops at the ID, so the flag is parsed on each side of it.
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() == 0 {
			return errUsage
		}
		id := flags.Arg(0)
		if err := flags.Parse(flags.Args()[1:]); err != nil {
			return err
		}
		if flags.NArg() > 0 {
			return errUsage
		}
		return tree(ctx, c, id, *asJSON, out)
	case len(args) == 2 && args[0] == "close":
		return closeOperant(ctx, c, args[1])
	case len(args) == 3 && args[0] == "revive" && args[2] != "":
		return revive(ctx, c, open, args[1], from, args[2], out)
	}
	return errUsage
}

// start starts a root, its Origin holding only a budget of tokens where one is given.
func start(ctx context.Context, c client.Client, name, file, id string, budget uint64, out io.Writer) error {
	charter, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if !json.Valid(charter) {
		return fmt.Errorf("%s is not JSON", file)
	}
	payload := &commonpb.Payload{Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingProtoJSON)}, Data: charter}
	id = cmp.Or(id, name+"-"+time.Now().UTC().Format("20060102-150405"))
	input := []any{converter.NewRawValue(payload)}
	if budget > 0 {
		input = append(input, nil, &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}})
	}
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: taskQueue}, name, input...); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, id)
	return err
}

// send signals the current run of the Operant, through any continue-as-new.
func send(ctx context.Context, c client.Client, id, from, text string) error {
	return noRunning(id, c.SignalWorkflow(ctx, id, "", operant.MessageSignalName, &operantv1.MessageInput{From: from, Text: text}))
}

// noRunning words the server's not-found for a person.
func noRunning(id string, err error) error {
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return fmt.Errorf("%s: no running Operant", id)
	}
	return err
}

// closeOperant asks the Operant to close: one whose definition sets Close or
// Idle wraps up, then archives, and any other ends as a cancel does, which cancels its sub-Operants.
func closeOperant(ctx context.Context, c client.Client, id string) error {
	return noRunning(id, operant.Close(ctx, c, id))
}

// revive starts the closed Operant id again from its latest archive record,
// the text its Agent's first Message, and prints the ID.
func revive(ctx context.Context, c client.Client, open func() (transcript.Store, error), id, from, text string, out io.Writer) error {
	store, err := open()
	if err != nil {
		return fmt.Errorf("%s: reading its archive: %w", id, err)
	}
	if _, err := operant.Revive(ctx, c, store, id, operant.ReviveOptions{Text: text, From: from}); errors.Is(err, operant.ErrNotArchived) {
		return fmt.Errorf("%s: no archive record", id)
	} else if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, id)
	return err
}

// node is one Operant of a tree. Phase is the close status for an ended run,
// and ? where the run did not answer GetStatus.
type node struct {
	ID         string `json:"id"`
	Phase      string `json:"phase"`
	Waiting    bool   `json:"waiting"`
	Result     string `json:"result"` // output, quit, failed or none; ? where unread
	Escalation string `json:"escalation,omitempty"`
	// Requesting is set while the Operant waits on a grant, with what it asked for.
	Requesting *requesting `json:"requesting,omitempty"`
	Subs       []*node     `json:"subs,omitempty"`
}

// requesting is the BudgetRequest an Operant waiting on a grant sends: what
// it has drawn and the budget it holds, unset where it holds none.
type requesting struct {
	Spent  uint64  `json:"spent"`
	Budget *uint64 `json:"budget,omitempty"`
}

func (r *requesting) String() string {
	if r.Budget == nil {
		return fmt.Sprintf("requesting: %d tokens spent, no budget held", r.Spent)
	}
	return fmt.Sprintf("requesting: %d tokens spent of %d", r.Spent, *r.Budget)
}

// tree prints the Operant and, by recursion over GetStatus, every sub-Operant
// it started, closed ones included.
func tree(ctx context.Context, c client.Client, id string, asJSON bool, out io.Writer) error {
	if _, err := c.DescribeWorkflow(ctx, id, ""); err != nil {
		return noRunning(id, err)
	}
	root := read(ctx, c, id, "")
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(root)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	var print func(n *node, depth int)
	print = func(n *node, depth int) {
		waiting := "-"
		if n.Waiting {
			waiting = "waiting"
		}
		line := strings.Repeat("  ", depth) + n.ID + "\t" + n.Phase + "\t" + waiting + "\t" + n.Result
		if n.Escalation != "" {
			line += fmt.Sprintf("\tescalation: %q", n.Escalation)
		}
		if n.Requesting != nil {
			line += "\t" + n.Requesting.String()
		}
		_, _ = fmt.Fprintln(w, line) //nolint:errcheck // a tabwriter reports its sink's error on Flush
		for _, s := range n.Subs {
			print(s, depth+1)
		}
	}
	print(root, 0)
	return w.Flush()
}

// read builds the node of one Operant. failed is why its delegator records
// that it ended without a Result.
func read(ctx context.Context, c client.Client, id, failed string) *node {
	n := &node{ID: id, Phase: "?", Result: "?"}
	if failed != "" {
		n.Result = resultKind(nil, failed)
	}
	desc, err := c.DescribeWorkflow(ctx, id, "")
	if err != nil {
		return n
	}
	if st := desc.Status; st != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		n.Phase = strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(st.String(), "WORKFLOW_EXECUTION_STATUS_"), "_", " "))
	}
	status, err := operant.GetStatus(ctx, c, id)
	if err != nil {
		return n
	}
	if n.Phase == "?" {
		n.Phase = strings.ToLower(strings.TrimPrefix(status.GetPhase().String(), "PHASE_"))
	}
	n.Waiting = status.GetWaiting()
	n.Result = resultKind(status.GetResult(), failed)
	n.Escalation = status.GetEscalation().GetText()
	if sp := status.GetSpend(); sp.GetRequested() {
		n.Requesting = &requesting{Spent: sp.GetSpent() + sp.GetReserved()}
		if sp.GetBudget() != nil {
			b := sp.GetBudget().GetTokens()
			n.Requesting.Budget = &b
		}
	}
	subs := status.GetSubs().GetSubs()
	for _, sid := range slices.Sorted(maps.Keys(subs)) {
		n.Subs = append(n.Subs, read(ctx, c, sid, subs[sid].GetFailed()))
	}
	return n
}

// result prints the Result as the worker encoded it, so it needs no Output type.
func result(ctx context.Context, c client.Client, id string, out io.Writer) error {
	value, err := c.QueryWorkflow(ctx, id, "", operant.GetResultQueryName)
	if err != nil {
		return err
	}
	var raw converter.RawValue
	if err := value.Get(&raw); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\n", raw.Payload().GetData())
	return err
}

// query prints what the query answers, as the worker encoded it: the Verdicts
// the Agent recorded, the Ledger of the calls the workflow answered, or the
// grant it recorded at its start.
func query(ctx context.Context, c client.Client, id, name string, out io.Writer) error {
	value, err := c.QueryWorkflow(ctx, id, "", name)
	if err != nil {
		return err
	}
	var raw converter.RawValue
	if err := value.Get(&raw); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\n", raw.Payload().GetData())
	return err
}

// ledger prints the Operant's Ledger as the worker encoded it, or as its latest
// archive record holds it where Temporal no longer holds the run.
func ledger(ctx context.Context, c client.Client, open func() (transcript.Store, error), id string, out io.Writer) error {
	err := query(ctx, c, id, operant.GetLedgerQueryName, out)
	if !gone(err) {
		return err
	}
	store, err := openArchive(id, open)
	if err != nil {
		return err
	}
	held, err := operant.GetArchivedLedger(ctx, store, id)
	if err != nil {
		return noArchive(id, err)
	}
	data, err := protojson.Marshal(held)
	if err != nil {
		return err
	}
	return printJSON(out, data)
}

// openArchive opens the store an archive record is read from, for an Operant
// Temporal no longer holds.
func openArchive(id string, open func() (transcript.Store, error)) (transcript.Store, error) {
	store, err := open()
	if err != nil {
		return nil, fmt.Errorf("%s: no running Operant; reading its archive: %w", id, err)
	}
	return store, nil
}

// noArchive words an archive read's missing record for a person.
func noArchive(id string, err error) error {
	if errors.Is(err, operant.ErrNotArchived) {
		return fmt.Errorf("%s: no running Operant and no archive record", id)
	}
	return err
}

// printJSON prints data compacted, as the live and the archived reads both
// answer, since protojson's spacing varies by build.
func printJSON(out io.Writer, data []byte) error {
	var compact bytes.Buffer
	if err := json.Compact(&compact, data); err == nil {
		data = compact.Bytes()
	}
	_, err := fmt.Fprintf(out, "%s\n", data)
	return err
}

// gone reports whether err is Temporal's answer for a run it does not hold: a
// workflow that never was, or whose closed history its namespace's retention deleted. Any
// other error, a worker that did not answer included, is not a missing run.
func gone(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound)
}

// resultKind names what a Result holds. failed is the delegator's record of a
// sub that ended without one.
func resultKind(res *operantv1.Result, failed string) string {
	switch {
	case failed != "":
		return "failed"
	case res.GetOutput() != nil:
		return "output"
	case res.GetQuit() != "":
		return "quit"
	}
	return "none"
}

// printTranscript prints the conversation of the Operant's Agent, as of its
// latest model call: one block per message, by role, with its tool calls and
// their outputs, whose lines after the first are indented by two spaces.
func printTranscript(ctx context.Context, c client.Client, open func() (transcript.Store, error), id string, out io.Writer) error {
	var ref *agentv1.TranscriptRef
	var store transcript.Store
	status, err := operant.GetStatus(ctx, c, id)
	switch {
	case gone(err):
		if store, err = openArchive(id, open); err != nil {
			return err
		}
		record, err := operant.LatestArchive(ctx, store, id)
		if err != nil {
			return noArchive(id, err)
		}
		if ref = record.GetResume().GetAgent().GetTranscript(); ref == nil {
			_, err = fmt.Fprintf(out, "%s: its archive record holds no transcript\n", id)
			return err
		}
	case err != nil:
		return err
	default:
		if ref = status.GetTranscript(); ref == nil {
			_, err = fmt.Fprintf(out, "%s: no transcript yet: the run predates transcript-v1 or has made no model call\n", id)
			return err
		}
		if store, err = open(); err != nil {
			return err
		}
	}
	messages, err := transcript.ReadAll(ctx, store, ref)
	if err != nil {
		return fmt.Errorf("%s: %w", id, err)
	}
	for i, m := range messages {
		if i > 0 {
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(out, "[%s]\n", m.GetRole()); err != nil {
			return err
		}
		if m.GetContent() != "" {
			if _, err := fmt.Fprintln(out, m.GetContent()); err != nil {
				return err
			}
		}
		for _, call := range m.GetToolCalls() {
			if _, err := fmt.Fprintf(out, "call %s %s: %s\n", call.GetId(), call.GetName(), call.GetInput()); err != nil {
				return err
			}
		}
		for _, o := range m.GetToolOutputs() {
			kind := "output"
			if o.GetError() {
				kind = "error"
			}
			if _, err := fmt.Fprintf(out, "%s %s: %s\n", kind, o.GetToolCallId(), strings.ReplaceAll(o.GetOutput(), "\n", "\n  ")); err != nil {
				return err
			}
			if img := o.GetImage(); img != nil {
				if _, err := fmt.Fprintf(out, "image %s: %s %dx%d\n", o.GetToolCallId(), img.GetMediaType(), img.GetWidth(), img.GetHeight()); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
