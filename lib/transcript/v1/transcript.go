package transcript

import (
	"container/list"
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

	"golang.org/x/sync/errgroup"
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

// DefaultCacheBytes is the bound of a Transcript's cache unless CacheBytes sets one.
const DefaultCacheBytes = 64 << 20

// Option configures a Transcript.
type Option func(*Transcript)

// CacheBytes bounds the cache at n bytes of marshalled pages.
func CacheBytes(n int) Option {
	return func(t *Transcript) { t.capacity = n }
}

// Transcript is held per worker. It caches the pages it has verified, by their
// keys, the least recently used dropped first once their marshalled sizes
// pass its bound; a page larger than the bound is never cached.
type Transcript struct {
	store    Store
	capacity int

	mu    sync.Mutex
	size  int
	order *list.List               // of *cachedPage, most recently used first
	pages map[string]*list.Element // never handed out
}

type cachedPage struct {
	key  string
	page *pb.Page
	size int
}

func New(store Store, opts ...Option) *Transcript {
	t := &Transcript{store: store, capacity: DefaultCacheBytes, order: list.New(), pages: map[string]*list.Element{}}
	for _, opt := range opts {
		opt(t)
	}
	return t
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
	t.cache(ref.GetId(), hash, own, len(data))
	return &pb.TranscriptRef{
		Id:     ref.GetId(),
		Length: page.Start + uint32(len(messages)),
		Head:   hash,
	}, nil
}

// readParallelism bounds the page fetches one Read has in flight.
const readParallelism = 8

// Read returns copies of the prefix's messages. The pages it does not hold are
// fetched in parallel, bounded, from one listing: a page's key names its start,
// so the pages up to the ref's length are known before any is read, and the
// chain is walked over them afterwards.
func (t *Transcript) Read(ctx context.Context, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	if ref.GetHead() == "" {
		if ref.GetLength() != 0 {
			return nil, fmt.Errorf("%w: %d messages named with no head", ErrLength, ref.GetLength())
		}
		return nil, nil
	}
	if ref.GetLength() == 0 {
		return nil, fmt.Errorf("%w: a head named with no messages", ErrLength)
	}
	var (
		fetched *fetchedPages // the pages this Read fetched, by hash
		chain   [][]*pb.Message
		hash    = ref.GetHead()
		end     = ref.GetLength() // the start the page after this one must have
	)
	for hash != "" {
		var (
			page *pb.Page
			ok   bool
		)
		if fetched == nil {
			if page, ok = t.cached(ref.GetId(), hash); !ok {
				var err error
				if fetched, err = t.fetchAll(ctx, ref.GetId(), ref.GetLength()); err != nil {
					return nil, err
				}
			}
		}
		// Once this Read has fetched, it reads only what it holds.
		if fetched != nil {
			page, ok = fetched.pages[hash]
		}
		if !ok {
			if err := fetched.failed[hash]; err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("%w: %s", ErrMissing, hash)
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

func (t *Transcript) cached(id, hash string) (*pb.Page, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.pages[id+"/"+hash]
	if !ok {
		return nil, false
	}
	t.order.MoveToFront(e)
	return e.Value.(*cachedPage).page, true
}

// cache holds page under its key, size its marshalled bytes, dropping the least
// recently used pages until the cache is within its bound.
func (t *Transcript) cache(id, hash string, page *pb.Page, size int) {
	if size > t.capacity {
		return
	}
	k := id + "/" + hash
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.pages[k]; ok {
		return
	}
	t.pages[k] = t.order.PushFront(&cachedPage{key: k, page: page, size: size})
	t.size += size
	for t.size > t.capacity {
		oldest := t.order.Remove(t.order.Back()).(*cachedPage)
		delete(t.pages, oldest.key)
		t.size -= oldest.size
	}
}

// fetchedPages is what one fetchAll got, by hash: the pages it found cached or
// fetched and verified, held for its Read whatever the cache drops since, and
// the error of each that did not verify.
type fetchedPages struct {
	pages  map[string]*pb.Page
	failed map[string]error
}

// fetchAll lists the transcript's pages and fetches those that start below
// length and are not cached, readParallelism at a time, caching each that
// verifies. A page that fails is reported by its hash and only if the chain
// reaches it: a store may hold orphans. A failed listing is an error, and so
// is ctx ending, after which no fetch starts.
func (t *Transcript) fetchAll(ctx context.Context, id string, length uint32) (*fetchedPages, error) {
	listed, err := t.store.List(ctx, id+"/")
	if err != nil {
		return nil, fmt.Errorf("transcript: list pages: %w", err)
	}
	var (
		mu  sync.Mutex
		got = &fetchedPages{pages: map[string]*pb.Page{}, failed: map[string]error{}}
		g   errgroup.Group
	)
	g.SetLimit(readParallelism)
	for _, k := range listed {
		if ctx.Err() != nil {
			break
		}
		start, hash, ok := splitKey(strings.TrimPrefix(k, id+"/"))
		if !ok || start >= length {
			continue
		}
		if page, ok := t.cached(id, hash); ok {
			mu.Lock()
			got.pages[hash] = page
			mu.Unlock()
			continue
		}
		g.Go(func() error {
			if ctx.Err() != nil {
				return nil
			}
			page, err := t.fetch(ctx, id, k, hash)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				got.failed[hash] = err
			} else {
				got.pages[hash] = page
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("transcript: read pages: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("transcript: read pages: %w", err)
	}
	return got, nil
}

// splitKey reads a key's start and hash after its id.
func splitKey(rest string) (start uint32, hash string, ok bool) {
	s, hash, ok := strings.Cut(rest, "-")
	n, err := strconv.ParseUint(s, 10, 32)
	if !ok || err != nil || hash == "" {
		return 0, "", false
	}
	return uint32(n), hash, true
}

// fetch gets the page at k, verifies it against hash and caches it.
func (t *Transcript) fetch(ctx context.Context, id, k, hash string) (*pb.Page, error) {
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
	page := &pb.Page{}
	if err := proto.Unmarshal(data, page); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrTampered, hash, err)
	}
	if k != key(id, page.Start, hash) {
		return nil, fmt.Errorf("%w: %s does not match its key", ErrTampered, hash)
	}
	t.cache(id, hash, page, len(data))
	return page, nil
}
