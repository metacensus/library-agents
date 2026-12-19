// Package bound holds the ceiling on a text entering an Agent's context, and
// the paging and eliding that keep a text under it. Workflow code runs them,
// a gate's feedback among it, so a change to any needs a new change ID.
package bound

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"
)

const (
	// HeadSize and TailSize are what an elided text keeps of its start and end.
	HeadSize    = 8 << 10
	TailSize    = 24 << 10
	TextCeiling = HeadSize + TailSize
)

var marker = regexp.MustCompile(`(?m)^\[\d+ bytes elided\]\n`)

// Join is head, then the n bytes elided after it marked where there are any,
// then tail and line.
func Join(head, tail string, n int64, line string) string {
	if n > 0 {
		head = EndLine(head) + fmt.Sprintf("[%d bytes elided]\n", n)
	}
	return strings.ToValidUTF8(EndLine(head+tail)+line, "\uFFFD")
}

// Elide joins the pages a process's output was read in, each a command
// result's text under its status line, span bytes of output in all. Past the
// ceiling, or where a page elided some, it keeps the head of the first and
// the tail of the last, marked with the bytes of span between them; the last
// page's status line ends it, and the others' are dropped.
func Elide(pages []string, span int64) string {
	bodies := make([]string, len(pages))
	var size int
	elided := false
	for i, p := range pages {
		bodies[i] = p[:strings.LastIndexByte(p, '\n')+1]
		size += len(bodies[i])
		elided = elided || marker.MatchString(bodies[i])
	}
	last := pages[len(pages)-1]
	status := last[len(bodies[len(bodies)-1]):]
	if !elided && size <= TextCeiling {
		return Join(strings.Join(bodies, ""), "", 0, status)
	}
	head := bodies[0]
	if at := marker.FindStringIndex(head); at != nil {
		head = head[:at[0]]
	}
	head = head[:min(len(head), HeadSize)]
	var tail string
	for i := len(bodies) - 1; i >= 0 && len(tail) < TailSize; i-- {
		part := bodies[i]
		if at := marker.FindAllStringIndex(part, -1); at != nil {
			tail = part[at[len(at)-1][1]:] + tail
			break
		}
		if i == 0 {
			part = part[len(head):]
		}
		tail = part + tail
	}
	tail = tail[max(0, len(tail)-TailSize):]
	return Join(head, tail, span-int64(len(head)+len(tail)), status)
}

// WholeLines keeps text's whole lines within the ceiling.
func WholeLines(text []byte) (kept []byte, cut bool) {
	if len(text) <= TextCeiling {
		return text, false
	}
	return text[:bytes.LastIndexByte(text[:TextCeiling+1], '\n')+1], true
}

// From is doc from line first on, with the lines doc holds, an unended last
// one among them.
func From(doc []byte, first uint64, name string) (text []byte, total uint64, err error) {
	total = uint64(bytes.Count(doc, []byte("\n")))
	if len(doc) > 0 && doc[len(doc)-1] != '\n' {
		total++
	}
	if err := InRange(first, total, name); err != nil {
		return nil, 0, err
	}
	text = doc
	for range first - 1 {
		_, text, _ = bytes.Cut(text, []byte("\n"))
	}
	return text, total, nil
}

// InRange refuses a first line past the last of name's total.
func InRange(first, total uint64, name string) error {
	if first > max(total, 1) {
		return fmt.Errorf("offset %d is past line %d, the last of %s", first, total, name)
	}
	return nil
}

// Page keeps the whole lines of text, line first on of total, within the
// ceiling, under a status line whose next, where lines are left, is the call
// reading on from offset. last is first-1 where it keeps none.
func Page(text []byte, first, total uint64, next func(offset uint64) string) (output string, last uint64, cut bool) {
	kept, cut := WholeLines(text)
	lone := cut && len(kept) == 0
	if lone {
		kept = text[:TextCeiling]
	}
	// A line left unended is the file's last, or the lone one cut.
	n := uint64(bytes.Count(kept, []byte("\n")))
	if len(kept) > 0 && kept[len(kept)-1] != '\n' {
		n++
	}
	last = first + n - 1
	status := []string{"empty"}
	if n > 0 {
		status[0] = fmt.Sprintf("lines %d-%d of %d", first, last, total)
	}
	switch {
	case lone:
		status = append(status, fmt.Sprintf("line %d cut at %d KiB", first, TextCeiling>>10))
	case cut:
		status = append(status, fmt.Sprintf("cut at %d KiB", TextCeiling>>10))
	}
	if n > 0 && last < total {
		status = append(status, next(last+1))
	}
	return WithStatus(strings.ToValidUTF8(string(kept), ""), status...), last, cut
}

// WithStatus ends output in a status line of parts.
func WithStatus(output string, parts ...string) string {
	return EndLine(output) + "[" + strings.Join(parts, "; ") + "]"
}

// EndLine ends a non-empty s in a newline.
func EndLine(s string) string {
	if s == "" || strings.HasSuffix(s, "\n") {
		return s
	}
	return s + "\n"
}
