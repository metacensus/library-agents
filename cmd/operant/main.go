// Command operant starts an Operant from a Charter file, messages it, and
// reads its Result. The Charter goes as the file's JSON, which the Operant's
// workflow decodes strictly. It reaches TEMPORAL_ADDRESS in TEMPORAL_NAMESPACE,
// by default Temporal's local localhost:7233 and namespace default.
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
	"os"
	"os/user"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	temporallog "go.temporal.io/sdk/log"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

// taskQueue is the operant worker's (twf/deploy).
const taskQueue = "operant"

var errUsage = errors.New("usage: operant start <Name> <charter.json> [-id ID] | operant send <ID> <text> | operant result <ID>")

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
		HostPort:  cmp.Or(os.Getenv("TEMPORAL_ADDRESS"), "localhost:7233"),
		Namespace: cmp.Or(os.Getenv("TEMPORAL_NAMESPACE"), "default"),
		Logger:    temporallog.NewStructuredLogger(slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn}))),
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
	err := c.SignalWorkflow(ctx, id, "", operant.MessageSignalName, &operantv1.MessageInput{From: from, Text: text})
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return fmt.Errorf("%s: no running Operant", id)
	}
	return err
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
