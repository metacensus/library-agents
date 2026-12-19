package operant

import (
	"fmt"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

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

// take empties the inbox into the next turn.
func (b *inbox) take() []*operantv1.Entry {
	entries := b.entries
	b.entries = nil
	return entries
}

// render is the text the model reads (spec Inbox).
func render(e *operantv1.Entry) string {
	if e.GetKind() == operantv1.Kind_KIND_MESSAGE {
		return fmt.Sprintf("Message from %s:\n%s", e.GetFrom(), e.GetText())
	}
	return e.GetText()
}

func feedbackEntry(text string) *operantv1.Entry {
	return &operantv1.Entry{Kind: operantv1.Kind_KIND_FEEDBACK, Text: text}
}
