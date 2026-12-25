package transcript

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// FirstRef is the ref of an empty transcript: its id is the workflow id,
// escaped into one segment so that a reviewer's `<operant id>/review/...` never
// lists under its Operant's, then the first run id of the chain.
func FirstRef(workflowID, firstRunID string) *pb.TranscriptRef {
	return &pb.TranscriptRef{Id: url.PathEscape(workflowID) + "/" + firstRunID}
}

// Transcript reads and appends pages through a Store. It is held per worker:
// it keeps the pages it has verified, so a Read of a head it has seen
// fetches nothing.
type Transcript struct {
	store Store

	mu    sync.Mutex
	pages map[string]*pb.Page // verified, by hash
}

func New(store Store) *Transcript {
	return &Transcript{store: store, pages: map[string]*pb.Page{}}
}

func key(id string, start uint32, hash string) string {
	return fmt.Sprintf("%s/%d-%s", id, start, hash)
}

// Append writes the messages as one page after ref's prefix and returns the
// ref through them. A retry that carries other messages writes another key,
// and the earlier page is never read.
func (t *Transcript) Append(ctx context.Context, ref *pb.TranscriptRef, messages []*pb.Message) (*pb.TranscriptRef, error) {
	page := &pb.Page{Prev: ref.GetHead(), Start: ref.GetLength(), Messages: messages}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(page)
	if err != nil {
		return nil, fmt.Errorf("transcript: marshal page: %w", err)
	}
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	if err := t.store.Put(ctx, key(ref.GetId(), page.Start, hash), data); err != nil {
		return nil, fmt.Errorf("transcript: put page: %w", err)
	}
	t.mu.Lock()
	t.pages[hash] = page
	t.mu.Unlock()
	return &pb.TranscriptRef{
		Id:     ref.GetId(),
		Length: page.Start + uint32(len(messages)),
		Head:   hash,
	}, nil
}

// Read returns exactly the prefix ref names. It walks back from the head by
// each page's prev and checks every page against its key, and the chain
// against the length; pages off the chain are ignored. A page that is missing
// or altered, or a chain of another length, is an error.
func (t *Transcript) Read(ctx context.Context, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	if ref.GetHead() == "" {
		if ref.GetLength() != 0 {
			return nil, fmt.Errorf("transcript: %d messages named with no head", ref.GetLength())
		}
		return nil, nil
	}
	var (
		keys  map[string]string // hash to key, listed on the first miss
		chain [][]*pb.Message
		hash  = ref.GetHead()
		end   = ref.GetLength() // the start the page after this one must have
	)
	for hash != "" {
		page, err := t.page(ctx, ref.GetId(), hash, &keys)
		if err != nil {
			return nil, err
		}
		n := uint32(len(page.Messages))
		if page.Start+n != end {
			return nil, fmt.Errorf("transcript: page %s holds messages %d to %d, want to end at %d", hash, page.Start, page.Start+n, end)
		}
		chain = append(chain, page.Messages)
		end = page.Start
		hash = page.Prev
	}
	if end != 0 {
		return nil, fmt.Errorf("transcript: the first page starts at %d, not 0", end)
	}
	slices.Reverse(chain)
	return slices.Concat(chain...), nil
}

// page returns the verified page with hash, from the cache or the store.
func (t *Transcript) page(ctx context.Context, id, hash string, keys *map[string]string) (*pb.Page, error) {
	t.mu.Lock()
	page, ok := t.pages[hash]
	t.mu.Unlock()
	if ok {
		return page, nil
	}
	if *keys == nil {
		listed, err := t.store.List(ctx, id+"/")
		if err != nil {
			return nil, fmt.Errorf("transcript: list pages: %w", err)
		}
		*keys = map[string]string{}
		for _, k := range listed {
			if i := strings.LastIndex(k, "-"); i >= 0 {
				(*keys)[k[i+1:]] = k
			}
		}
	}
	k, ok := (*keys)[hash]
	if !ok {
		return nil, fmt.Errorf("transcript: page %s is missing", hash)
	}
	data, err := t.store.Get(ctx, k)
	if err != nil {
		return nil, fmt.Errorf("transcript: get page %s: %w", hash, err)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != hash {
		return nil, fmt.Errorf("transcript: page %s does not match its hash", hash)
	}
	page = &pb.Page{}
	if err := proto.Unmarshal(data, page); err != nil {
		return nil, fmt.Errorf("transcript: unmarshal page %s: %w", hash, err)
	}
	startText := strings.TrimPrefix(k, id+"/")
	startText, _, _ = strings.Cut(startText, "-")
	start, err := strconv.ParseUint(startText, 10, 32)
	if err != nil || uint32(start) != page.Start {
		return nil, errors.New("transcript: page " + hash + " does not match its key's start")
	}
	t.mu.Lock()
	t.pages[hash] = page
	t.mu.Unlock()
	return page, nil
}
