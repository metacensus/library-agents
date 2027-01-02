package agent

import (
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// Transcribed is activities over a transcript. A call naming one is sent to
// activities whole: the transcript's prefix, then its append, in its context.
// Once the call returns, its append and reply are written as one page, and the
// output carries the new ref; a failed call writes nothing. A call naming no
// transcript, as in a run recorded before transcript-v1, passes as it is.
func Transcribed(activities pb.AgentsActivities, t *transcript.Transcript) pb.AgentsActivities {
	return transcribed{activities, t}
}

type transcribed struct {
	pb.AgentsActivities
	transcript *transcript.Transcript
}

func (x transcribed) CallModel(ctx context.Context, in *pb.CallModelInput) (*pb.CallModelOutput, error) {
	ref := in.GetTranscript()
	if ref == nil {
		return x.AgentsActivities.CallModel(ctx, in)
	}
	prefix, err := x.transcript.Read(ctx, ref)
	if err != nil {
		return nil, err
	}
	whole := &pb.CallModelInput{
		Context:  &pb.Context{Messages: append(prefix, in.GetAppend()...)},
		Tools:    in.GetTools(),
		Model:    in.GetModel(),
		Provider: in.GetProvider(),
		Effort:   in.GetEffort(), MaxOutput: in.GetMaxOutput(), Endpoint: in.GetEndpoint(), Zdr: in.GetZdr(), Timeout: in.GetTimeout(),
	}
	out, err := x.AgentsActivities.CallModel(ctx, whole)
	if err != nil {
		return nil, err
	}
	// The provider's output may be held elsewhere, as a scripted one's is.
	out = proto.CloneOf(out)
	if out.Transcript, err = x.transcript.Append(ctx, ref, append(slices.Clone(in.GetAppend()), out.GetReply())); err != nil {
		return nil, err
	}
	return out, nil
}
