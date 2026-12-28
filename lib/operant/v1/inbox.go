package operant

import (
	"bytes"
	"encoding/json"
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

// closingNotice opens a wrap-up turn's notice, which the definition's Close follows.
const closingNotice = "You have been closed, and this is your last turn."

// inbox is what the Agent's next turn reads.
type inbox struct {
	entries []*operantv1.Entry
	// held is set while a failed relet's entries wait for the next Message.
	held bool
}

func resumeInbox(resume *operantv1.Resume) inbox {
	b := inbox{held: resume.GetHeld()}
	for _, text := range resume.GetInbox() { //nolint:staticcheck // deprecated, and read here alone
		b.add(&operantv1.Entry{Text: text})
	}
	b.add(resume.GetEntries()...)
	return b
}

func (b *inbox) add(e ...*operantv1.Entry) {
	b.entries = append(b.entries, e...)
}

func (b *inbox) unread() bool {
	return len(b.entries) > 0 && !b.held
}

// render is the text the model reads (spec Inbox).
func render(e *operantv1.Entry) string {
	switch e.GetKind() {
	case operantv1.Kind_KIND_MESSAGE:
		return fmt.Sprintf("Message from %s:\n%s", e.GetFrom(), e.GetText())
	case operantv1.Kind_KIND_SUB_RESULT:
		return renderSubResult(e)
	case operantv1.Kind_KIND_ESCALATION:
		return fmt.Sprintf("Escalation from %s:\n%s\nAnswer it with answer(to: %q).", e.GetFrom(), e.GetText(), e.GetFrom())
	case operantv1.Kind_KIND_ANSWER:
		return "Answer from your delegator:\n" + e.GetText()
	case operantv1.Kind_KIND_INFLUENCE:
		return "From your delegator:\n" + e.GetText()
	case operantv1.Kind_KIND_CLOSING:
		if e.GetText() == "" {
			return closingNotice
		}
		return closingNotice + "\n" + e.GetText()
	}
	return e.GetText()
}

// renderSubResult reads the OperantResult an entry carries: its Result as
// compact protojson, or the end it reports.
func renderSubResult(e *operantv1.Entry) string {
	in := &operantv1.OperantResult{}
	if err := e.GetPayload().UnmarshalTo(in); err != nil {
		return e.GetText()
	}
	if in.GetFailed() != "" {
		return fmt.Sprintf("%s ended without a Result:\n%s", e.GetFrom(), in.GetFailed())
	}
	var out bytes.Buffer
	data, err := protojson.Marshal(in.GetResult())
	if err == nil {
		err = json.Compact(&out, data) // protojson's spacing varies by build
	}
	if err != nil {
		return e.GetText()
	}
	return fmt.Sprintf("Result from %s:\n%s", e.GetFrom(), out.String())
}

func feedbackEntry(text string) *operantv1.Entry {
	return &operantv1.Entry{Kind: operantv1.Kind_KIND_FEEDBACK, Text: text}
}
