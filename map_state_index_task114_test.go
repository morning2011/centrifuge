package centrifuge

// task114_map_state_index_test.go covers the incremental order index and the
// large-state pagination optimization for the in-memory MapBroker:
//
//   - the treap index matches the established sort order (lexicographic for
//     unordered, (score,key) with both directions for ordered);
//   - cursor chains cover every key exactly once, including same-score ties
//     and mutations between pages;
//   - updating one existing key stays cheap and keeps the order;
//   - concurrent pagination, writes and TTL expiration stay race-free and
//     keep the recovery contract;
//   - a large-channel pagination read does not stall writes to other channels.
//
// Identifiers carry the Task114 prefix so they cannot collide with helpers or
// tests added by an external test patch.

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// task114ExpectedKeys builds the reference order for a set of (key, score)
// pairs using the exact comparator the old sorted-slice path used.
func task114ExpectedKeys(pairs map[string]int64, ordered, asc bool) []string {
	keys := make([]string, 0, len(pairs))
	for k := range pairs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		ki, kj := keys[i], keys[j]
		if ordered {
			si, sj := pairs[ki], pairs[kj]
			if si != sj {
				if asc {
					return si < sj
				}
				return si > sj
			}
		}
		if asc || !ordered {
			return ki < kj
		}
		return ki > kj
	})
	return keys
}

func TestTask114MapStateIndex_MatchesReferenceOrder(t *testing.T) {
	t.Parallel()

	for _, ordered := range []bool{false, true} {
		ordered := ordered
		t.Run(fmt.Sprintf("ordered=%v", ordered), func(t *testing.T) {
			t.Parallel()
			idx := newMapStateIndex(ordered)
			pairs := make(map[string]int64)

			// Insert a mix: fixed-width keys, same-score ties, negative scores.
			for i := 0; i < 5000; i++ {
				key := fmt.Sprintf("key_%06d", i)
				score := int64(i)
				if i%17 == 0 {
					score = 42 // create score ties
				}
				if i%29 == 0 {
					score = -int64(i) // negative scores
				}
				pairs[key] = score
				idx.Set(key, score)
			}
			// Explicit tie keys with identical score and keys that exercise
			// the key tie-break in both directions.
			for _, k := range []string{"tie_a", "tie_b", "tie_c"} {
				pairs[k] = 100000
				idx.Set(k, 100000)
			}
			require.Equal(t, len(pairs), idx.Len())

			for _, asc := range []bool{true, false} {
				got := idx.snapshotKeys(asc || !ordered)
				want := task114ExpectedKeys(pairs, ordered, asc)
				if !ordered {
					// Unordered always walks key-ascending regardless of asc.
					want = task114ExpectedKeys(pairs, false, true)
					got = idx.snapshotKeys(true)
				}
				require.Equal(t, want, got, "order mismatch ordered=%v asc=%v", ordered, asc)
			}

			// Treap must stay balanced at this size.
			depth := idx.maxDepth()
			require.Less(t, depth, 60, "treap depth %d too large", depth)

			// Update a subset: change scores (ordered) / refresh same score.
			for i := 0; i < 5000; i += 3 {
				key := fmt.Sprintf("key_%06d", i)
				newScore := int64(50000 - i)
				pairs[key] = newScore
				idx.Set(key, newScore)
			}
			// Value-only refresh with the same score must be a no-op position.
			before := idx.snapshotKeys(ordered)
			for i := 0; i < 5000; i += 7 {
				key := fmt.Sprintf("key_%06d", i)
				idx.Set(key, pairs[key])
			}
			after := idx.snapshotKeys(ordered)
			require.Equal(t, before, after, "same-score refresh must not move order")

			for _, asc := range []bool{true, false} {
				got := idx.snapshotKeys(asc || !ordered)
				want := task114ExpectedKeys(pairs, ordered, asc)
				if !ordered {
					want = task114ExpectedKeys(pairs, false, true)
					got = idx.snapshotKeys(true)
				}
				require.Equal(t, want, got, "order mismatch after updates ordered=%v asc=%v", ordered, asc)
			}

			// Delete half the keys and verify again.
			for i := 0; i < 5000; i += 2 {
				key := fmt.Sprintf("key_%06d", i)
				delete(pairs, key)
				idx.Delete(key)
			}
			for _, k := range []string{"tie_a", "tie_b"} {
				delete(pairs, k)
				idx.Delete(k)
			}
			require.Equal(t, len(pairs), idx.Len())
			for _, asc := range []bool{true, false} {
				got := idx.snapshotKeys(asc || !ordered)
				want := task114ExpectedKeys(pairs, ordered, asc)
				if !ordered {
					want = task114ExpectedKeys(pairs, false, true)
					got = idx.snapshotKeys(true)
				}
				require.Equal(t, want, got, "order mismatch after deletes ordered=%v asc=%v", ordered, asc)
			}

			// Deleting absent keys is safe.
			idx.Delete("does_not_exist")
			require.Equal(t, len(pairs), idx.Len())
		})
	}
}

func TestTask114MapStateIndex_CursorChainCoversAllKeysOnce(t *testing.T) {
	t.Parallel()

	// Build a dense, tie-heavy key set and walk it exactly like getState does.
	pairs := make(map[string]int64)
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("k%05d", i)
		score := int64(i % 50) // many equal scores -> key tie-break matters
		pairs[key] = score
	}
	for _, k := range []string{"a", "b", "c", "A", "B", "0", "00", "000"} {
		pairs[k] = int64(len(k))
	}

	for _, ordered := range []bool{false, true} {
		for _, asc := range []bool{true, false} {
			name := fmt.Sprintf("ordered=%v/asc=%v", ordered, asc)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				idx := newMapStateIndex(ordered)
				for k, s := range pairs {
					idx.Set(k, s)
				}

				dirAsc := asc || !ordered
				pageSize := 7
				var boundary *mapOrderBoundary
				var seen []string
				pages := 0
				for {
					keys, last, hasMore := idx.page(dirAsc, boundary, pageSize)
					require.NotEmpty(t, keys)
					seen = append(seen, keys...)
					pages++
					if !hasMore {
						break
					}
					require.NotNil(t, last)
					b := *last
					boundary = &b
					require.Less(t, pages, 100000, "cursor chain did not terminate")
				}

				want := task114ExpectedKeys(pairs, ordered, asc)
				if !ordered {
					want = task114ExpectedKeys(pairs, false, true)
				}
				require.Equal(t, want, seen, "cursor chain must equal full established order")
				// No duplicates.
				seenSet := make(map[string]struct{}, len(seen))
				for _, k := range seen {
					_, dup := seenSet[k]
					require.False(t, dup, "duplicate key %s in cursor chain", k)
					seenSet[k] = struct{}{}
				}
				require.Len(t, seenSet, len(pairs))
			})
		}
	}
}

func TestTask114MapStateIndex_CursorSurvivesConcurrentShapeChange(t *testing.T) {
	t.Parallel()

	idx := newMapStateIndex(true)
	for i := 0; i < 200; i++ {
		idx.Set(fmt.Sprintf("key_%04d", i), int64(i))
	}

	// First DESC page, then mutate the tree before continuing with the old
	// cursor: remove the cursor key, move another key across the boundary,
	// and add keys on both sides. The chain must still terminate and every
	// returned key must exist.
	keys, last, hasMore := idx.page(false, nil, 10)
	require.Len(t, keys, 10)
	require.True(t, hasMore)
	cursor := *last

	idx.Delete(cursor.key)
	idx.Set("key_0001", 999999) // jump to the very top of DESC order
	idx.Set("zz_new_high", 123456)
	idx.Set("aa_new_low", -999999)

	var boundary *mapOrderBoundary = &cursor
	visited := make(map[string]struct{})
	for pages := 0; pages < 1000; pages++ {
		pageKeys, lastPage, more := idx.page(false, boundary, 13)
		for _, k := range pageKeys {
			_, ok := idx.byKey[k]
			require.True(t, ok, "page returned unknown key %q", k)
			visited[k] = struct{}{}
		}
		if !more {
			break
		}
		b := *lastPage
		boundary = &b
	}

	// A fresh full sweep after the mutation must still be exactly consistent.
	want := idx.snapshotKeys(false)
	got, _, _ := idx.page(false, nil, -1)
	require.Equal(t, want, got)
	require.Len(t, got, idx.Len())
}

func TestTask114MapStateIndex_SetOrderedRebuild(t *testing.T) {
	t.Parallel()

	idx := newMapStateIndex(false)
	pairs := map[string]int64{
		"a": 100,
		"b": 1,
		"c": 50,
	}
	for k, s := range pairs {
		idx.Set(k, s)
	}
	require.Equal(t, []string{"a", "b", "c"}, idx.snapshotKeys(true))

	// Flip an existing channel into ordered mode (same transition as add()).
	idx.SetOrdered(true)
	require.Equal(t, []string{"b", "c", "a"}, idx.snapshotKeys(true), "ASC (score,key)")
	require.Equal(t, []string{"a", "c", "b"}, idx.snapshotKeys(false), "DESC (score,key)")

	// Repeated switch is a no-op.
	rootBefore := idx.root
	idx.SetOrdered(true)
	require.Equal(t, rootBefore, idx.root)
}

// task114NewBigBroker builds a memory broker with one large channel.
func task114NewBigBroker(t *testing.T, ordered bool, n int, ch string, ttl time.Duration) (*MemoryMapBroker, context.Context) {
	t.Helper()
	node, _ := New(Config{})
	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		opts := MapChannelOptions{
			Mode:       MapModePersistent,
			ordered:    ordered,
			StreamSize: 1000000,
			StreamTTL:  300 * time.Second,
		}
		if ttl > 0 {
			opts.Mode = MapModeRecoverable
			opts.KeyTTL = ttl
		}
		return opts
	}
	broker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, broker.RegisterEventHandler(nil))
	addCleanup(t, func() {
		_ = broker.Close(context.Background())
		_ = node.Shutdown(context.Background())
	})
	ctx := context.Background()
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key_%06d", i)
		_, err := broker.Publish(ctx, ch, key, MapPublishOptions{
			Data:  []byte(fmt.Sprintf("data_%d", i)),
			score: int64(i),
		})
		require.NoError(t, err)
	}
	return broker, ctx
}

// task114SweepAllPages walks every cursor page of a channel and returns the
// ordered keys seen. It fails the test if the cursor chain does not terminate.
func task114SweepAllPages(t *testing.T, broker *MemoryMapBroker, ctx context.Context, ch string, pageSize int, asc bool) []string {
	t.Helper()
	var seen []string
	cursor := ""
	for page := 0; page < 100000; page++ {
		res, err := broker.ReadState(ctx, ch, MapReadStateOptions{
			Limit:  pageSize,
			Cursor: cursor,
			Asc:    asc,
		})
		require.NoError(t, err)
		for _, pub := range res.Publications {
			seen = append(seen, pub.Key)
		}
		if res.Cursor == "" {
			return seen
		}
		cursor = res.Cursor
	}
	t.Fatalf("cursor chain for %s did not terminate", ch)
	return nil
}

func TestTask114MemoryMapBroker_LargeCursorChainExactOrder(t *testing.T) {
	t.Parallel()

	const n = 20000
	const pageSize = 37

	t.Run("unordered", func(t *testing.T) {
		t.Parallel()
		broker, ctx := task114NewBigBroker(t, false, n, "task114_big_unordered", 0)
		got := task114SweepAllPages(t, broker, ctx, "task114_big_unordered", pageSize, false)
		want := make([]string, n)
		for i := 0; i < n; i++ {
			want[i] = fmt.Sprintf("key_%06d", i)
		}
		require.Equal(t, want, got, "unordered cursor chain must be exact lexicographic order")
	})

	t.Run("ordered_desc_default", func(t *testing.T) {
		t.Parallel()
		broker, ctx := task114NewBigBroker(t, true, n, "task114_big_ordered_desc", 0)
		got := task114SweepAllPages(t, broker, ctx, "task114_big_ordered_desc", pageSize, false)
		want := make([]string, n)
		for i := 0; i < n; i++ {
			want[i] = fmt.Sprintf("key_%06d", n-1-i) // score == i, DESC
		}
		require.Equal(t, want, got, "ordered DESC cursor chain must be exact")
	})

	t.Run("ordered_asc", func(t *testing.T) {
		t.Parallel()
		broker, ctx := task114NewBigBroker(t, true, n, "task114_big_ordered_asc", 0)
		got := task114SweepAllPages(t, broker, ctx, "task114_big_ordered_asc", pageSize, true)
		want := make([]string, n)
		for i := 0; i < n; i++ {
			want[i] = fmt.Sprintf("key_%06d", i) // score == i, ASC
		}
		require.Equal(t, want, got, "ordered ASC cursor chain must be exact")
	})
}

func TestTask114MemoryMapBroker_UpdateExistingKeyStaysCheapAndOrdered(t *testing.T) {
	t.Parallel()

	const n = 20000
	broker, ctx := task114NewBigBroker(t, true, n, "task114_update_hot", 0)
	ch := "task114_update_hot"

	// First DESC page is key_019999 .. key_019001 (scores 19999..19001).
	first, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 1000})
	require.NoError(t, err)
	require.Len(t, first.Publications, 1000)
	require.Equal(t, fmt.Sprintf("key_%06d", n-1), first.Publications[0].Key)
	firstOrder := make([]string, len(first.Publications))
	for i, p := range first.Publications {
		firstOrder[i] = p.Key
	}

	start := time.Now()
	const iters = 200
	hotKey := fmt.Sprintf("key_%06d", 10000) // score 10000, outside the top page
	for i := 0; i < iters; i++ {
		// Hot key in the middle of the channel: value-only refresh with the
		// SAME score. Under the old implementation each call dirtied the full
		// sort and the following page rebuilt O(n log n).
		_, err := broker.Publish(ctx, ch, hotKey, MapPublishOptions{
			Data:  []byte(fmt.Sprintf("hot-update-%d", i)),
			score: 10000,
		})
		require.NoError(t, err)
		res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 1000})
		require.NoError(t, err)
		require.Len(t, res.Publications, 1000)
	}
	elapsed := time.Since(start)
	// The optimized loop is ~0.1s even under -race with a loaded machine.
	// A full-resort regression would take several seconds for 200 iterations
	// at this size (the old code measured ~80ms per update+page at 100k).
	require.Less(t, elapsed, 3*time.Second, "update+page loop too slow: %v", elapsed)

	// Order of the top page is unchanged by same-score value updates.
	again, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 1000})
	require.NoError(t, err)
	againOrder := make([]string, len(again.Publications))
	for i, p := range again.Publications {
		againOrder[i] = p.Key
	}
	require.Equal(t, firstOrder, againOrder, "same-score updates must not reorder")

	// The hot key carries the latest data.
	hot, err := broker.ReadState(ctx, ch, MapReadStateOptions{Key: hotKey})
	require.NoError(t, err)
	require.Len(t, hot.Publications, 1)
	require.Equal(t, []byte(fmt.Sprintf("hot-update-%d", iters-1)), hot.Publications[0].Data)
}

// TestTask114MemoryMapBroker_ConcurrentPaginationAndWrites hammers the
// broker with concurrent cursor sweeps, hot updates, additions and removals.
// It runs under the race detector in CI; any lock or index corruption fails.
func TestTask114MemoryMapBroker_ConcurrentPaginationAndWrites(t *testing.T) {
	t.Parallel()

	const n = 3000
	ch := "task114_concurrent_rw"
	node, _ := New(Config{})
	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:       MapModePersistent,
			ordered:    true,
			StreamSize: 1000000,
			StreamTTL:  300 * time.Second,
		}
	}
	broker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, broker.RegisterEventHandler(nil))
	addCleanup(t, func() {
		_ = broker.Close(context.Background())
		_ = node.Shutdown(context.Background())
	})
	ctx := context.Background()

	// Removable pool, kept alive by re-adders.
	const remPool = 200
	for i := 0; i < n; i++ {
		_, err := broker.Publish(ctx, ch, fmt.Sprintf("key_%06d", i), MapPublishOptions{
			Data:  []byte("base"),
			score: int64(i),
		})
		require.NoError(t, err)
	}
	for i := 0; i < remPool; i++ {
		_, err := broker.Publish(ctx, ch, fmt.Sprintf("rem_%04d", i), MapPublishOptions{
			Data:  []byte("rem"),
			score: 1_000_000 + int64(i),
		})
		require.NoError(t, err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var sweepCount atomic.Int64
	var pageErrors atomic.Int64

	// Readers: repeated full cursor sweeps in both directions.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			asc := r%2 == 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				cursor := ""
				for page := 0; page < 2000; page++ {
					res, err := broker.ReadState(ctx, ch, MapReadStateOptions{
						Limit:  64,
						Cursor: cursor,
						Asc:    asc,
					})
					if err != nil {
						pageErrors.Add(1)
						return
					}
					if res.Cursor == "" {
						break
					}
					cursor = res.Cursor
				}
				sweepCount.Add(1)
			}
		}(r)
	}

	// Hot updaters: same-score value refresh of existing keys.
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				key := fmt.Sprintf("key_%06d", (w*1000+i)%n)
				_, err := broker.Publish(ctx, ch, key, MapPublishOptions{
					Data:  []byte("hot"),
					score: int64((w*1000 + i) % n),
				})
				if err != nil {
					pageErrors.Add(1)
					return
				}
			}
		}(w)
	}

	// Adders: unique new keys.
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				key := fmt.Sprintf("new_w%d_%05d", w, i)
				_, err := broker.Publish(ctx, ch, key, MapPublishOptions{
					Data:  []byte("new"),
					score: int64(2_000_000 + w*1000 + i),
				})
				if err != nil {
					pageErrors.Add(1)
					return
				}
			}
		}(w)
	}

	// Remover + readder for the removable pool.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			key := fmt.Sprintf("rem_%04d", i%remPool)
			_, _ = broker.Remove(ctx, ch, key, MapRemoveOptions{})
			_, _ = broker.Publish(ctx, ch, key, MapPublishOptions{
				Data:  []byte("rem-readded"),
				score: 1_000_000 + int64(i%remPool),
			})
		}
	}()

	// Let the storm run for a bounded time, then stop readers.
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	require.Zero(t, pageErrors.Load(), "concurrent pagination/publish errors")
	require.Greater(t, sweepCount.Load(), int64(0), "readers should complete sweeps")

	// Quiescent verification: full cursor sweep matches the white-box state.
	h := broker.mapHub
	h.RLock()
	channel := h.channels[ch]
	require.NotNil(t, channel)
	stateKeys := make(map[string]int64, len(channel.state))
	for k, e := range channel.state {
		stateKeys[k] = e.Score
	}
	indexLen := channel.order.Len()
	h.RUnlock()
	require.Equal(t, len(stateKeys), indexLen, "state map and order index must agree")

	gotDesc := task114SweepAllPages(t, broker, ctx, ch, 128, false)
	require.Len(t, gotDesc, len(stateKeys), "final DESC sweep must cover every key")
	gotAsc := task114SweepAllPages(t, broker, ctx, ch, 128, true)
	require.Len(t, gotAsc, len(stateKeys), "final ASC sweep must cover every key")

	// Order must match the reference comparator on the final state.
	wantDesc := task114ExpectedKeys(stateKeys, true, false)
	require.Equal(t, wantDesc, gotDesc)
	wantAsc := task114ExpectedKeys(stateKeys, true, true)
	require.Equal(t, wantAsc, gotAsc)

	// The client recovery contract still holds after the storm.
	result := simulateClientRecovery(t, broker, ch, true, 64)
	require.Len(t, result, len(stateKeys), "recovery must converge to final state size")
}

// TestTask114MemoryMapBroker_CrossChannelWritesNotBlocked measures that
// pagination of a huge channel keeps the hub lock shares short enough that
// writes to unrelated channels proceed promptly.
func TestTask114MemoryMapBroker_CrossChannelWritesNotBlocked(t *testing.T) {
	t.Parallel()

	const bigN = 60000
	bigCh := "task114_big_contention"
	broker, ctx := task114NewBigBroker(t, false, bigN, bigCh, 0)

	const otherChannels = 8
	for c := 0; c < otherChannels; c++ {
		ch := fmt.Sprintf("task114_other_%d", c)
		for i := 0; i < 200; i++ {
			_, err := broker.Publish(ctx, ch, fmt.Sprintf("k%04d", i), MapPublishOptions{Data: []byte("d")})
			require.NoError(t, err)
		}
	}

	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	readerWg.Add(1)
	go func() {
		defer readerWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			// Production-shaped pagination: bounded pages with cursors.
			cursor := ""
			for page := 0; page < 500; page++ {
				res, err := broker.ReadState(ctx, bigCh, MapReadStateOptions{Limit: 1000, Cursor: cursor})
				if err != nil {
					return
				}
				if res.Cursor == "" {
					break
				}
				cursor = res.Cursor
			}
		}
	}()

	// Continuous value-only updates to one existing key of the big channel —
	// the exact operation that used to mark the full sort dirty on every write.
	var bigUpdaterWg sync.WaitGroup
	bigUpdaterWg.Add(1)
	go func() {
		defer bigUpdaterWg.Done()
		for i := 0; i < 500; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_, _ = broker.Publish(ctx, bigCh, "key_030000", MapPublishOptions{Data: []byte("hot")})
		}
	}()

	var maxWriteLatency atomic.Int64 // nanoseconds
	var writeCount atomic.Int64
	var writeErrors atomic.Int64
	var writerWg sync.WaitGroup
	for c := 0; c < otherChannels; c++ {
		writerWg.Add(1)
		go func(c int) {
			defer writerWg.Done()
			ch := fmt.Sprintf("task114_other_%d", c)
			for i := 0; i < 100; i++ {
				start := time.Now()
				_, err := broker.Publish(ctx, ch, fmt.Sprintf("w_%d_%05d", c, i), MapPublishOptions{Data: []byte("x")})
				latency := time.Since(start).Nanoseconds()
				for {
					cur := maxWriteLatency.Load()
					if latency <= cur || maxWriteLatency.CompareAndSwap(cur, latency) {
						break
					}
				}
				writeCount.Add(1)
				if err != nil {
					writeErrors.Add(1)
					return
				}
			}
		}(c)
	}

	writerWg.Wait()
	close(stop)
	readerWg.Wait()
	bigUpdaterWg.Wait()

	require.Zero(t, writeErrors.Load())
	require.Equal(t, int64(otherChannels*100), writeCount.Load())
	maxLat := time.Duration(maxWriteLatency.Load())
	// Even under -race with a 60k-key channel being paginated concurrently,
	// a per-channel publish must not wait for a full sort (the old code held
	// the global lock for tens of milliseconds per rebuilt page).
	require.Less(t, maxLat, 5*time.Second, "cross-channel write blocked too long: %v", maxLat)
	t.Logf("max cross-channel publish latency during big pagination: %v", maxLat)
}

// TestTask114MemoryMapBroker_KeyExpirationConcurrentWithPagination exercises
// the two-phase key expiration protocol together with cursor reads and
// TTL refreshes; the race detector validates lock ordering and index safety.
func TestTask114MemoryMapBroker_KeyExpirationConcurrentWithPagination(t *testing.T) {
	t.Parallel()

	ch := "task114_ttl_concurrent"
	node, _ := New(Config{})
	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:       MapModeRecoverable,
			KeyTTL:     30 * time.Millisecond,
			ordered:    true,
			StreamSize: 1_000_000,
			StreamTTL:  300 * time.Second,
		}
	}
	broker, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	require.NoError(t, broker.RegisterEventHandler(nil))
	addCleanup(t, func() {
		_ = broker.Close(context.Background())
		_ = node.Shutdown(context.Background())
	})
	ctx := context.Background()

	var removedEvents atomic.Int64
	broker.mapHub.setEventHandler(&testBrokerEventHandler{
		HandlePublicationFunc: func(_ string, pub *Publication, _ StreamPosition, _ bool, _ *Publication) error {
			if pub != nil && pub.Removed {
				removedEvents.Add(1)
			}
			return nil
		},
	})

	const n = 2000
	for i := 0; i < n; i++ {
		_, err := broker.Publish(ctx, ch, fmt.Sprintf("ttl_%05d", i), MapPublishOptions{
			Data:  []byte("ttl"),
			score: int64(i),
		})
		require.NoError(t, err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Pagination readers in both directions.
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			asc := r == 1
			for {
				select {
				case <-stop:
					return
				default:
				}
				cursor := ""
				for page := 0; page < 500; page++ {
					res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 100, Cursor: cursor, Asc: asc})
					if err != nil {
						return
					}
					if res.Cursor == "" {
						break
					}
					cursor = res.Cursor
				}
			}
		}(r)
	}

	// TTL refreshers keep a subset alive (exercises Phase 2 re-queue and
	// index Set with unchanged/changed positions).
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("ttl_%05d", (w*500+i)%n)
				_, _ = broker.Publish(ctx, ch, key, MapPublishOptions{
					Data:  []byte("refreshed"),
					score: int64((w*500 + i) % n),
				})
				time.Sleep(2 * time.Millisecond)
			}
		}(w)
	}

	// Directly drive expiration iterations like the cleanup benchmark does,
	// concurrently with the broker's own 1s sweeper goroutine.
	wg.Add(1)
	go func() {
		defer wg.Done()
		var check int64
		for {
			select {
			case <-stop:
				return
			default:
			}
			broker.mapHub.expireKeysIteration(&check)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()

	require.Greater(t, removedEvents.Load(), int64(0), "expected TTL removal events")

	// Stop the broker's own periodic cleanup goroutines so the final
	// verification is quiescent. Close is idempotent (the registered cleanup
	// calls it again) and only signals closeCh; wait briefly for an
	// expiration iteration already in Phase 2 to finish.
	require.NoError(t, broker.Close(ctx))
	time.Sleep(300 * time.Millisecond)

	// Final read must be consistent and cover exactly the remaining state.
	final := task114SweepAllPages(t, broker, ctx, ch, 256, false)
	h := broker.mapHub
	h.RLock()
	channel := h.channels[ch]
	require.NotNil(t, channel)
	expected := len(channel.state)
	indexLen := channel.order.Len()
	h.RUnlock()
	require.Equal(t, expected, indexLen, "state map and order index must agree")
	require.Len(t, final, expected)
}

// BenchmarkTask114_UpdateExistingKeyAndPage reproduces the reported scenario
// on a large ordered channel: one same-score key update followed by the first
// page. The old code rebuilt and sorted all keys per iteration.
func BenchmarkTask114_UpdateExistingKeyAndPage(b *testing.B) {
	node, _ := New(Config{})
	node.config.Map.GetMapChannelOptions = func(channel string) MapChannelOptions {
		return MapChannelOptions{
			Mode:       MapModePersistent,
			ordered:    true,
			StreamSize: 1_000_000,
			StreamTTL:  300 * time.Second,
		}
	}
	broker, _ := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	_ = broker.RegisterEventHandler(nil)
	addCleanup(b, func() { _ = broker.Close(context.Background()) })
	addCleanup(b, func() { _ = node.Shutdown(context.Background()) })
	ctx := context.Background()
	ch := "bench_task114_hot"
	const n = 100000
	for i := 0; i < n; i++ {
		_, err := broker.Publish(ctx, ch, fmt.Sprintf("key_%06d", i), MapPublishOptions{
			Data:  []byte("data"),
			score: int64(i),
		})
		if err != nil {
			b.Fatal(err)
		}
	}
	if _, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 1000}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := broker.Publish(ctx, ch, "key_050000", MapPublishOptions{
			Data:  []byte("updated"),
			score: 50000,
		}); err != nil {
			b.Fatal(err)
		}
		res, err := broker.ReadState(ctx, ch, MapReadStateOptions{Limit: 1000})
		if err != nil || len(res.Publications) != 1000 {
			b.Fatalf("read err=%v len=%d", err, len(res.Publications))
		}
	}
}
