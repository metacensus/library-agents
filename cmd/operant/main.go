// Command operant starts an Operant from a Charter file, messages it, reads
// its Result and its guard Verdicts, prints the tree of it and its
// sub-Operants, and closes it. The Charter goes as the file's JSON, which the
// Operant's workflow decodes strictly. It reaches TEMPORAL_ADDRESS in
// TEMPORAL_NAMESPACE, by default localhost:7233 and namespace default.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"maps"
	"os"
	"os/user"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

// taskQueue is the operant worker's (twf/deploy).
const taskQueue = "operant"

var errUsage = errors.New("usage: operant start <Name> <charter.json> [-id ID] | operant send <ID> <text> (answers an escalation) | operant result <ID> | operant verdicts <ID> | operant tree <ID> [-json] | operant close <ID>")

func main() {
	log.SetFlags(0)
	c, err := client.NewLazyClient(clientOptions(os.Stderr))
	if err != nil {
		log.Fatal(err)
	}
	from := "unknown"
	if me, err := user.Current(); err == nil {
		from = me.Username
	}
	err = run(context.Background(), c, from, os.Args[1:], os.Stdout)
	c.Close()
	if err != nil {
		log.Fatal(err)
	}
}

// clientOptions logs the client's warnings and errors to w: the SDK's default
// logger writes every level to stdout, which would mix its lines into the ID
// that start prints.
func clientOptions(w io.Writer) client.Options {
	return client.Options{
		HostPort:      cmp.Or(os.Getenv("TEMPORAL_ADDRESS"), "localhost:7233"),
		Namespace:     cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "default"),
		DataConverter: codec.Converter(),
		Logger:        temporallog.NewStructuredLogger(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn}))),
	}
}

func run(ctx context.Context, c client.Client, from string, args []string, out io.Writer) error {
	switch {
	case len(args) >= 3 && args[0] == "start":
		flags := flag.NewFlagSet("start", flag.ContinueOnError)
		id := flags.String("id", "", "workflow ID; <Name>-<YYYYMMDD-HHMMSS> when unset")
		if err := flags.Parse(args[3:]); err != nil {
			return err
		}
		if flags.NArg() > 0 {
			return errUsage
		}
		return start(ctx, c, args[1], args[2], *id, out)
	case len(args) == 3 && args[0] == "send" && args[2] != "":
		return send(ctx, c, args[1], from, args[2])
	case len(args) == 2 && args[0] == "result":
		return result(ctx, c, args[1], out)
	case len(args) == 2 && args[0] == "verdicts":
		return verdicts(ctx, c, args[1], out)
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
	}
	return errUsage
}

func start(ctx context.Context, c client.Client, name, file, id string, out io.Writer) error {
	charter, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if !json.Valid(charter) {
		return fmt.Errorf("%s is not JSON", file)
	}
	payload := &commonpb.Payload{Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingProtoJSON)}, Data: charter}
	id = cmp.Or(id, name+"-"+time.Now().UTC().Format("20060102-150405"))
	if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: taskQueue}, name, converter.NewRawValue(payload)); err != nil {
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

// closeOperant request-cancels the Operant, which cancels its sub-Operants.
func closeOperant(ctx context.Context, c client.Client, id string) error {
	return noRunning(id, c.CancelWorkflow(ctx, id, ""))
}

// node is one Operant of a tree. Phase is the close status for an ended run,
// and ? where the run did not answer GetStatus.
type node struct {
	ID         string  `json:"id"`
	Phase      string  `json:"phase"`
	Waiting    bool    `json:"waiting"`
	Result     string  `json:"result"` // output, quit, failed or none; ? where unread
	Escalation string  `json:"escalation,omitempty"`
	Subs       []*node `json:"subs,omitempty"`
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

// verdicts prints every Verdict the Agent recorded, as the worker encoded them.
func verdicts(ctx context.Context, c client.Client, id string, out io.Writer) error {
	value, err := c.QueryWorkflow(ctx, id, "", operant.GetVerdictsQueryName)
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
