package transcript

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

var (
	// ErrMissing is a page the chain names that the store does not hold.
	ErrMissing = errors.New("transcript: page missing")
	// ErrTampered is a page whose bytes or key do not match its hash.
	ErrTampered = errors.New("transcript: page tampered")
	// ErrLength is a chain that does not hold the ref's length.
	ErrLength = errors.New("transcript: wrong length")
)

// FirstRef is the ref of an empty transcript.
func FirstRef(workflowID, firstRunID string) *pb.TranscriptRef {
	return &pb.TranscriptRef{Id: url.PathEscape(workflowID) + "/" + firstRunID}
}

// Transcript is held per worker. It caches the pages it has verified, by their
// keys, unbounded for now.
type Transcript struct {
	store Store

	mu    sync.Mutex
	pages map[string]*pb.Page // never handed out
}

func New(store Store) *Transcript {
	return &Transcript{store: store, pages: map[string]*pb.Page{}}
}

func key(id string, start uint32, hash string) string {
	return fmt.Sprintf("%s/%d-%s", id, start, hash)
}

func (t *Transcript) Append(ctx context.Context, ref *pb.TranscriptRef, messages []*pb.Message) (*pb.TranscriptRef, error) {
	if ref.GetId() == "" {
		return nil, errors.New("transcript: empty ref id")
	}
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
	// The cache holds its own copy, never the caller's messages.
	own := &pb.Page{}
	if err := proto.Unmarshal(data, own); err != nil {
		return nil, fmt.Errorf("transcript: unmarshal page: %w", err)
	}
	t.mu.Lock()
	t.pages[ref.GetId()+"/"+hash] = own
	t.mu.Unlock()
	return &pb.TranscriptRef{
		Id:     ref.GetId(),
		Length: page.Start + uint32(len(messages)),
		Head:   hash,
	}, nil
}

// Read returns copies of the prefix's messages.
func (t *Transcript) Read(ctx context.Context, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	if ref.GetHead() == "" {
		if ref.GetLength() != 0 {
			return nil, fmt.Errorf("%w: %d messages named with no head", ErrLength, ref.GetLength())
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
		if page.Start+uint32(len(page.Messages)) != end {
			return nil, fmt.Errorf("%w: page %s ends at %d, want %d", ErrLength, hash, page.Start+uint32(len(page.Messages)), end)
		}
		chain = append(chain, page.Messages)
		end = page.Start
		hash = page.Prev
	}
	if end != 0 {
		return nil, fmt.Errorf("%w: the first page starts at %d, not 0", ErrLength, end)
	}
	slices.Reverse(chain)
	var out []*pb.Message
	for _, ms := range chain {
		for _, m := range ms {
			out = append(out, proto.Clone(m).(*pb.Message))
		}
	}
	return out, nil
}

// page returns the verified page with hash, from the cache or the store.
func (t *Transcript) page(ctx context.Context, id, hash string, keys *map[string]string) (*pb.Page, error) {
	t.mu.Lock()
	page, ok := t.pages[id+"/"+hash]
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
		return nil, fmt.Errorf("%w: %s", ErrMissing, hash)
	}
	data, err := t.store.Get(ctx, k)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: %s", ErrMissing, hash)
	}
	if err != nil {
		return nil, fmt.Errorf("transcript: get page %s: %w", hash, err)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != hash {
		return nil, fmt.Errorf("%w: %s does not match its bytes", ErrTampered, hash)
	}
	page = &pb.Page{}
	if err := proto.Unmarshal(data, page); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrTampered, hash, err)
	}
	if k != key(id, page.Start, hash) {
		return nil, fmt.Errorf("%w: %s does not match its key", ErrTampered, hash)
	}
	t.mu.Lock()
	t.pages[id+"/"+hash] = page
	t.mu.Unlock()
	return page, nil
}
