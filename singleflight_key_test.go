package centrifuge

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Task 82 regression tests for the collision-free single-flight read key
// space (see singleflight_key.go). The identifiers are prefixed task82SF so
// they cannot collide with helpers/tests added by an external test patch.

// task82SFKeyGate synchronizes concurrent read calls: every wrapped read
// increments calls, signals entry on entered and blocks until release closes.
type task82SFKeyGate struct {
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func newTask82SFKeyGate() *task82SFKeyGate {
	return &task82SFKeyGate{
		entered: make(chan struct{}, 64),
		release: make(chan struct{}),
	}
}

func (g *task82SFKeyGate) enter() {
	g.calls.Add(1)
	select {
	case g.entered <- struct{}{}:
	default:
	}
	<-g.release
}

func (g *task82SFKeyGate) waitEntry(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for gated read entry (calls=%d)", g.calls.Load())
	}
}

func (g *task82SFKeyGate) waitCalls(t *testing.T, want int64) {
	t.Helper()
	require.Eventually(t, func() bool { return g.calls.Load() >= want }, 5*time.Second, 2*time.Millisecond,
		"expected %d broker reads, got %d", want, g.calls.Load())
}

func (g *task82SFKeyGate) open() { close(g.release) }

// task82SFBlockingBroker wraps a Broker and gates History calls.
type task82SFBlockingBroker struct {
	Broker
	gate *task82SFKeyGate
}

func (b *task82SFBlockingBroker) History(ch string, opts HistoryOptions) ([]*Publication, StreamPosition, error) {
	b.gate.enter()
	return b.Broker.History(ch, opts)
}

func (b *task82SFBlockingBroker) Close(ctx context.Context) error {
	if c, ok := b.Broker.(Closer); ok {
		return c.Close(ctx)
	}
	return nil
}

// task82SFBlockingMapBroker wraps a MemoryMapBroker and gates state/stream reads.
type task82SFBlockingMapBroker struct {
	*MemoryMapBroker
	gate *task82SFKeyGate
}

func (b *task82SFBlockingMapBroker) ReadState(ctx context.Context, ch string, opts MapReadStateOptions) (MapStateResult, error) {
	b.gate.enter()
	return b.MemoryMapBroker.ReadState(ctx, ch, opts)
}

func (b *task82SFBlockingMapBroker) ReadStream(ctx context.Context, ch string, opts MapReadStreamOptions) (MapStreamResult, error) {
	b.gate.enter()
	return b.MemoryMapBroker.ReadStream(ctx, ch, opts)
}

// task82SFKeyAtoms are strings that contain every separator/encoding hazard.
var task82SFKeyAtoms = []string{
	"", "ch1", "a,b", "a:b", "a,b:c", ",offset:1", ":", ",",
	"c,offset:1,epoch:e", "x,limit:9,key:", ",cursor:",
	"e,limit:5", "1,key:k", "cursor:abc", "rev_epoch:e1",
	"percent%25", "dot.dash-x_y~", "café", "nul\x00byte",
	"trailing,", "leading:", `{"json":1}`, "space value",
}

// TestTask82SFSingleFlightKeyEncoding pins the key-space contract: equal
// requests serialize to equal keys, and every distinct request tuple in a
// hostile parameter space gets a distinct key. It also asserts the exact
// separator collisions the old builders produced are gone.
func TestTask82SFSingleFlightKeyEncoding(t *testing.T) {
	t.Parallel()
	n := defaultNodeNoHandlers()
	defer func() { _ = n.Shutdown(context.Background()) }()

	// Identical inputs always produce identical keys.
	require.Equal(t,
		historySingleFlightKey("ch", HistoryOptions{Filter: HistoryFilter{Limit: 3, Reverse: true}}),
		historySingleFlightKey("ch", HistoryOptions{Filter: HistoryFilter{Limit: 3, Reverse: true}}))
	require.Equal(t,
		n.mapStateKey("ch", MapReadStateOptions{Cursor: "c", Limit: 2, Key: "k", Asc: true, AllowCached: true, Revision: &StreamPosition{Offset: 7, Epoch: "e"}}),
		n.mapStateKey("ch", MapReadStateOptions{Cursor: "c", Limit: 2, Key: "k", Asc: true, AllowCached: true, Revision: &StreamPosition{Offset: 7, Epoch: "e"}}))
	require.Equal(t,
		n.mapStreamKey("ch", MapReadStreamOptions{Filter: StreamFilter{Since: &StreamPosition{Offset: 4, Epoch: "e"}, Limit: 9, Reverse: true}, AllowCached: true}),
		n.mapStreamKey("ch", MapReadStreamOptions{Filter: StreamFilter{Since: &StreamPosition{Offset: 4, Epoch: "e"}, Limit: 9, Reverse: true}, AllowCached: true}))

	// Exact collisions of the old concatenated encoding must be distinct now.
	oldHistA := historySingleFlightKey("c,offset:1,epoch:e", HistoryOptions{Filter: HistoryFilter{Limit: 0}})
	oldHistB := historySingleFlightKey("c", HistoryOptions{Filter: HistoryFilter{Since: &StreamPosition{Offset: 1, Epoch: "e"}, Limit: 0}})
	require.NotEqual(t, oldHistA, oldHistB, "history channel/parameter separator collision")

	histEmbedA := historySingleFlightKey("sf-hist-c,offset:0,epoch:ep", HistoryOptions{Filter: HistoryFilter{Limit: 10}})
	histEmbedB := historySingleFlightKey("sf-hist-c", HistoryOptions{Filter: HistoryFilter{Since: &StreamPosition{Offset: 0, Epoch: "ep"}, Limit: 10}})
	require.NotEqual(t, histEmbedA, histEmbedB, "history embedded since-block collision")

	stateCrossA := n.mapStateKey("", MapReadStateOptions{Cursor: ",cursor:", Limit: 1})
	stateCrossB := n.mapStateKey(",cursor:", MapReadStateOptions{Cursor: "", Limit: 1})
	require.NotEqual(t, stateCrossA, stateCrossB, "map state channel/cursor separator collision")

	stateValA := n.mapStateKey("ch", MapReadStateOptions{Cursor: "x", Limit: 9})
	stateValB := n.mapStateKey("ch", MapReadStateOptions{Cursor: "x,limit:9,key:", Limit: 0})
	require.NotEqual(t, stateValA, stateValB, "map state cursor embedding collision")

	streamEmbedA := n.mapStreamKey("ms-base,since_offset:0,since_epoch:ep", MapReadStreamOptions{Filter: StreamFilter{Limit: 10}})
	streamEmbedB := n.mapStreamKey("ms-base", MapReadStreamOptions{Filter: StreamFilter{Since: &StreamPosition{Offset: 0, Epoch: "ep"}, Limit: 10}})
	require.NotEqual(t, streamEmbedA, streamEmbedB, "map stream embedded since-block collision")

	// Pointer presence is part of the key: nil Since/Revision differs from a
	// zero-valued position.
	require.NotEqual(t,
		historySingleFlightKey("ch", HistoryOptions{}),
		historySingleFlightKey("ch", HistoryOptions{Filter: HistoryFilter{Since: &StreamPosition{}}}),
	)
	require.NotEqual(t,
		n.mapStateKey("ch", MapReadStateOptions{Limit: 1}),
		n.mapStateKey("ch", MapReadStateOptions{Limit: 1, Revision: &StreamPosition{}}),
	)

	// Complete pairwise uniqueness sweeps over hostile string values.
	seenHistory := make(map[string]string)
	for _, ch := range task82SFKeyAtoms {
		sinceVariants := []*StreamPosition{nil, {Offset: 0, Epoch: ""}, {Offset: 1, Epoch: "e"}, {Offset: 2, Epoch: "a,b:c"}}
		for _, since := range sinceVariants {
			for _, limit := range []int{-1, 0, 1, 10} {
				for _, reverse := range []bool{false, true} {
					for _, ttl := range []time.Duration{0, time.Minute} {
						opts := HistoryOptions{Filter: HistoryFilter{Since: since, Limit: limit, Reverse: reverse}, MetaTTL: ttl}
						key := historySingleFlightKey(ch, opts)
						desc := "history"
						if prev, ok := seenHistory[key]; ok {
							t.Fatalf("history key collision:\n  %s\n  %+v\n  key=%q", prev, opts, key)
						}
						seenHistory[key] = desc
					}
				}
			}
		}
	}

	seenState := make(map[string]string)
	stateAtoms := task82SFKeyAtoms[:10] // keep the cartesian sweep bounded
	for _, ch := range stateAtoms {
		for _, cursor := range stateAtoms {
			for _, keyVal := range stateAtoms {
				for _, limit := range []int{0, 1, 2} {
					for _, asc := range []bool{false, true} {
						for _, cached := range []bool{false, true} {
							for _, rev := range []*StreamPosition{nil, {Offset: 42, Epoch: "e1"}} {
								opts := MapReadStateOptions{Cursor: cursor, Limit: limit, Key: keyVal, Asc: asc, AllowCached: cached, Revision: rev}
								key := n.mapStateKey(ch, opts)
								if prev, ok := seenState[key]; ok {
									t.Fatalf("map state key collision between %s and ch=%q cursor=%q key=%q limit=%d asc=%v cached=%v rev=%v; key=%q",
										prev, ch, cursor, keyVal, limit, asc, cached, rev, key)
								}
								seenState[key] = "state"
							}
						}
					}
				}
			}
		}
	}

	seenStream := make(map[string]string)
	for _, ch := range task82SFKeyAtoms {
		sinceVariants := []*StreamPosition{nil, {Offset: 0, Epoch: ""}, {Offset: 5, Epoch: "e2"}, {Offset: 1, Epoch: "e,limit:5"}}
		for _, since := range sinceVariants {
			for _, limit := range []int{0, 1, 20} {
				for _, reverse := range []bool{false, true} {
					for _, cached := range []bool{false, true} {
						opts := MapReadStreamOptions{Filter: StreamFilter{Since: since, Limit: limit, Reverse: reverse}, AllowCached: cached}
						key := n.mapStreamKey(ch, opts)
						if prev, ok := seenStream[key]; ok {
							t.Fatalf("map stream key collision:\n  %s\n  ch=%q opts=%+v key=%q", prev, ch, opts, key)
						}
						seenStream[key] = "stream"
					}
				}
			}
		}
	}
}

// TestTask82SFHistoryCollisionIsolation drives the exact old history collision
// pair through Node.History with single-flight on, holding the broker read
// open until both requests are in flight. With the old key encoding the second
// request joins the first's single-flight call and receives the wrong channel's
// result; with the fixed key space both reach their own broker read and each
// gets its own channel's publications.
func TestTask82SFHistoryCollisionIsolation(t *testing.T) {
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	origBroker := node.broker

	gate := newTask82SFKeyGate()
	wb := &task82SFBlockingBroker{Broker: origBroker, gate: gate}
	node.SetBroker(wb)
	node.config.UseSingleFlight = true

	baseCh := "task82-hist-base"
	_, top, err := origBroker.History(baseCh, HistoryOptions{Filter: HistoryFilter{Limit: 0}})
	require.NoError(t, err)
	require.NotEmpty(t, top.Epoch)

	_, err = node.Publish(baseCh, []byte("base-data"), WithHistory(10, time.Minute))
	require.NoError(t, err)

	weirdCh := "task82-hist-base,offset:0,epoch:" + top.Epoch
	_, err = node.Publish(weirdCh, []byte("weird-data"), WithHistory(10, time.Minute))
	require.NoError(t, err)

	optsWeird := HistoryOptions{Filter: HistoryFilter{Limit: 10}}
	optsBase := HistoryOptions{Filter: HistoryFilter{Since: &StreamPosition{Offset: 0, Epoch: top.Epoch}, Limit: 10}}

	type outcome struct {
		hr  HistoryResult
		err error
	}
	outcomes := make(chan outcome, 2)
	var wg sync.WaitGroup
	run := func(ch string, opts HistoryOptions) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hr, err := node.historyWithOptions(ch, opts)
			outcomes <- outcome{hr: hr, err: err}
		}()
	}

	run(weirdCh, optsWeird)
	gate.waitEntry(t) // leader (weird channel) is inside the broker read
	run(baseCh, optsBase)
	gate.waitCalls(t, 2) // fixed keys: the base read reaches the broker too
	gate.open()
	wg.Wait()
	close(outcomes)

	var sawBase, sawWeird bool
	for o := range outcomes {
		require.NoError(t, o.err)
		require.Len(t, o.hr.Publications, 1)
		switch string(o.hr.Publications[0].Data) {
		case "base-data":
			sawBase = true
		case "weird-data":
			sawWeird = true
		default:
			t.Fatalf("unexpected publication data %q (channel mix-up)", o.hr.Publications[0].Data)
		}
	}
	require.True(t, sawBase, "base channel result missing")
	require.True(t, sawWeird, "weird-named channel result missing")
	require.Equal(t, int64(2), gate.calls.Load())
}

// TestTask82SFHistoryIdenticalReadsMerge verifies that concurrent identical
// history reads coalesce into one broker call while every caller receives the
// same correct result.
func TestTask82SFHistoryIdenticalReadsMerge(t *testing.T) {
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	gate := newTask82SFKeyGate()
	wb := &task82SFBlockingBroker{Broker: node.broker, gate: gate}
	node.SetBroker(wb)
	node.config.UseSingleFlight = true

	ch := "task82-hist-merge"
	_, err := node.Publish(ch, []byte("merge-data"), WithHistory(10, time.Minute))
	require.NoError(t, err)

	const n = 12
	opts := HistoryOptions{Filter: HistoryFilter{Limit: 10}}
	results := make(chan HistoryResult, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		hr, err := node.historyWithOptions(ch, opts)
		if err != nil {
			errs <- err
		}
		results <- hr
	}()
	gate.waitEntry(t)

	for i := 0; i < n-1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hr, err := node.historyWithOptions(ch, opts)
			if err != nil {
				errs <- err
			}
			results <- hr
		}()
	}
	// Give the followers time to park in the leader's single-flight call.
	time.Sleep(250 * time.Millisecond)
	gate.open()
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	got := 0
	for hr := range results {
		require.Len(t, hr.Publications, 1)
		require.Equal(t, []byte("merge-data"), hr.Publications[0].Data)
		got++
	}
	require.Equal(t, n, got)
	require.Equal(t, int64(1), gate.calls.Load(), "identical reads must coalesce to one broker call")
}

// TestTask82SFMapStateCollisionIsolation exercises the map-state key collision
// where a separator-bearing cursor in one tuple serializes like the same text
// as another tuple's channel. Through the Node API the two requests must get
// distinct single-flight keys and both reach the broker.
func TestTask82SFMapStateCollisionIsolation(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	gate := newTask82SFKeyGate()
	mw := &task82SFBlockingMapBroker{MemoryMapBroker: broker, gate: gate}
	node.SetMapBroker(mw)

	ctx := context.Background()
	_, err := broker.Publish(ctx, ",cursor:", "k1", MapPublishOptions{Data: []byte(`"a"`)})
	require.NoError(t, err)
	_, err = broker.Publish(ctx, "", "k1", MapPublishOptions{Data: []byte(`"b"`)})
	require.NoError(t, err)

	reqA := MapReadStateOptions{Cursor: ",cursor:", Limit: 1} // channel ""
	reqB := MapReadStateOptions{Cursor: "", Limit: 1}         // channel ",cursor:"

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	read := func(ch string, opts MapReadStateOptions) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := node.MapStateRead(ctx, ch, opts)
			errCh <- err
		}()
	}

	read("", reqA)
	gate.waitEntry(t)
	read(",cursor:", reqB)
	gate.waitCalls(t, 2)
	gate.open()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	require.Equal(t, int64(2), gate.calls.Load())
}

// TestTask82SFMapStateIdenticalReadsMerge verifies coalescing for map state
// reads with identical parameters.
func TestTask82SFMapStateIdenticalReadsMerge(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	gate := newTask82SFKeyGate()
	mw := &task82SFBlockingMapBroker{MemoryMapBroker: broker, gate: gate}
	node.SetMapBroker(mw)

	ctx := context.Background()
	ch := "task82-state-merge"
	_, err := broker.Publish(ctx, ch, "k-merge", MapPublishOptions{Data: []byte(`"v"`)})
	require.NoError(t, err)

	const n = 10
	opts := MapReadStateOptions{Limit: 10}
	results := make(chan MapStateResult, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		res, err := node.MapStateRead(ctx, ch, opts)
		if err != nil {
			errs <- err
		}
		results <- res
	}()
	gate.waitEntry(t)

	for i := 0; i < n-1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := node.MapStateRead(ctx, ch, opts)
			if err != nil {
				errs <- err
			}
			results <- res
		}()
	}
	time.Sleep(250 * time.Millisecond)
	gate.open()
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	got := 0
	for res := range results {
		require.Len(t, res.Publications, 1)
		require.Equal(t, "k-merge", res.Publications[0].Key)
		got++
	}
	require.Equal(t, n, got)
	require.Equal(t, int64(1), gate.calls.Load())
}

// TestTask82SFMapStreamCollisionIsolation drives the map-stream version of the
// channel-embedding collision pair and asserts each request receives its own
// channel's stream entry.
func TestTask82SFMapStreamCollisionIsolation(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	gate := newTask82SFKeyGate()
	mw := &task82SFBlockingMapBroker{MemoryMapBroker: broker, gate: gate}
	node.SetMapBroker(mw)

	ctx := context.Background()
	baseCh := "task82-stream-base"
	top, err := broker.ReadStream(ctx, baseCh, MapReadStreamOptions{Filter: StreamFilter{Limit: 0}})
	require.NoError(t, err)
	require.NotEmpty(t, top.Position.Epoch)

	_, err = broker.Publish(ctx, baseCh, "k-base", MapPublishOptions{Data: []byte(`"base"`)})
	require.NoError(t, err)

	weirdCh := "task82-stream-base,since_offset:0,since_epoch:" + top.Position.Epoch
	_, err = broker.Publish(ctx, weirdCh, "k-weird", MapPublishOptions{Data: []byte(`"weird"`)})
	require.NoError(t, err)

	optsWeird := MapReadStreamOptions{Filter: StreamFilter{Limit: 10}}
	optsBase := MapReadStreamOptions{Filter: StreamFilter{Since: &StreamPosition{Offset: 0, Epoch: top.Position.Epoch}, Limit: 10}}

	type outcome struct {
		res MapStreamResult
		err error
	}
	outcomes := make(chan outcome, 2)
	var wg sync.WaitGroup
	read := func(ch string, opts MapReadStreamOptions) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := node.MapStreamRead(ctx, ch, opts)
			outcomes <- outcome{res: res, err: err}
		}()
	}

	read(weirdCh, optsWeird)
	gate.waitEntry(t)
	read(baseCh, optsBase)
	gate.waitCalls(t, 2)
	gate.open()
	wg.Wait()
	close(outcomes)

	var sawBase, sawWeird bool
	for o := range outcomes {
		require.NoError(t, o.err)
		require.Len(t, o.res.Publications, 1)
		switch o.res.Publications[0].Key {
		case "k-base":
			sawBase = true
		case "k-weird":
			sawWeird = true
		default:
			t.Fatalf("unexpected stream key %q (channel mix-up)", o.res.Publications[0].Key)
		}
	}
	require.True(t, sawBase && sawWeird)
	require.Equal(t, int64(2), gate.calls.Load())
}

// TestTask82SFMapStreamIdenticalReadsMerge verifies coalescing for identical
// map stream reads.
func TestTask82SFMapStreamIdenticalReadsMerge(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	gate := newTask82SFKeyGate()
	mw := &task82SFBlockingMapBroker{MemoryMapBroker: broker, gate: gate}
	node.SetMapBroker(mw)

	ctx := context.Background()
	ch := "task82-stream-merge"
	_, err := broker.Publish(ctx, ch, "k-stream-merge", MapPublishOptions{Data: []byte(`"v"`)})
	require.NoError(t, err)

	const n = 10
	opts := MapReadStreamOptions{Filter: StreamFilter{Limit: 10}}
	results := make(chan MapStreamResult, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		res, err := node.MapStreamRead(ctx, ch, opts)
		if err != nil {
			errs <- err
		}
		results <- res
	}()
	gate.waitEntry(t)

	for i := 0; i < n-1; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := node.MapStreamRead(ctx, ch, opts)
			if err != nil {
				errs <- err
			}
			results <- res
		}()
	}
	time.Sleep(250 * time.Millisecond)
	gate.open()
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
	got := 0
	for res := range results {
		require.NotEmpty(t, res.Publications)
		got++
	}
	require.Equal(t, n, got)
	require.Equal(t, int64(1), gate.calls.Load())
}

// TestTask82SFMapPaginationVersionAcrossUpdatesAndSwitch exercises the
// end-to-end properties the key fix protects: cursor pagination over a
// separator-bearing channel name stays on the right channel while concurrent
// updates land, revision/epoch state invalidates after a reset and recovers
// from the new epoch, and switching the backing map broker (cache/backend
// switch) still serves the switched channel's own state.
func TestTask82SFMapPaginationVersionAcrossUpdatesAndSwitch(t *testing.T) {
	node, broker := newTestNodeWithMapBroker(t)
	setTestMapChannelOptionsConverging(node)
	node.config.UseSingleFlight = true

	ctx := context.Background()
	// A channel name full of separator characters: every read key must keep
	// this channel isolated from parameter-derived lookalikes.
	ch := "task82-map:pages,channel:x"
	otherCh := "task82-map:pages,channel:y"

	for i := 0; i < 7; i++ {
		_, err := broker.Publish(ctx, ch, task82KeyName(i), MapPublishOptions{Data: []byte(`"v"`)})
		require.NoError(t, err)
	}
	for i := 0; i < 3; i++ {
		_, err := broker.Publish(ctx, otherCh, "other-"+task82KeyName(i), MapPublishOptions{Data: []byte(`"other"`)})
		require.NoError(t, err)
	}

	// Concurrent updates to the paginated channel and to a second hostile
	// channel while pagination runs.
	var updateWg sync.WaitGroup
	updateWg.Add(2)
	go func() {
		defer updateWg.Done()
		for i := 0; i < 10; i++ {
			_, _ = broker.Publish(ctx, ch, "update-"+task82KeyName(i), MapPublishOptions{Data: []byte(`"u"`)})
		}
	}()
	go func() {
		defer updateWg.Done()
		for i := 0; i < 5; i++ {
			_, _ = broker.Publish(ctx, otherCh, "other-update-"+task82KeyName(i), MapPublishOptions{Data: []byte(`"u"`)})
		}
	}()

	// Paginate the main channel with page size 2.
	gotKeys := make(map[string]int)
	cursor := ""
	var firstPos StreamPosition
	for page := 0; page < 64; page++ {
		res, err := node.MapStateRead(ctx, ch, MapReadStateOptions{Cursor: cursor, Limit: 2})
		require.NoError(t, err)
		if page == 0 {
			firstPos = res.Position
		}
		for _, pub := range res.Publications {
			gotKeys[pub.Key]++
		}
		cursor = res.Cursor
		if cursor == "" {
			break
		}
	}
	updateWg.Wait()

	for i := 0; i < 7; i++ {
		require.Contains(t, gotKeys, task82KeyName(i), "seed key %s missing from pagination", task82KeyName(i))
	}
	// Every returned entry belongs to the paginated channel's state keys.
	for key := range gotKeys {
		require.NotContains(t, key, "other-", "other channel's state leaked into pagination of %q", ch)
	}

	// The other hostile channel must paginate to its own keys only.
	otherRes, err := node.MapStateRead(ctx, otherCh, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	otherKeys := make(map[string]struct{}, len(otherRes.Publications))
	for _, pub := range otherRes.Publications {
		otherKeys[pub.Key] = struct{}{}
	}
	for i := 0; i < 3; i++ {
		require.Contains(t, otherKeys, "other-"+task82KeyName(i))
	}
	require.NotContains(t, otherKeys, task82KeyName(0))

	// Revision check against the first page's position is valid in the epoch.
	revRes, err := node.MapStateRead(ctx, ch, MapReadStateOptions{Limit: 1, Revision: &firstPos})
	require.NoError(t, err)
	require.Equal(t, firstPos.Epoch, revRes.Position.Epoch)

	// A reset (MapClear / stream recovery scenario) changes the epoch: the old
	// revision must be reported unrecoverable rather than matched to new data.
	require.NoError(t, broker.Clear(ctx, ch, MapClearOptions{}))
	_, err = node.MapStateRead(ctx, ch, MapReadStateOptions{Limit: 1, Revision: &firstPos})
	require.ErrorIs(t, err, ErrorUnrecoverablePosition)

	fresh, err := node.MapStateRead(ctx, ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Empty(t, fresh.Publications)
	require.NotEmpty(t, fresh.Position.Epoch)
	require.NotEqual(t, firstPos.Epoch, fresh.Position.Epoch)

	// Stream recovery from the new epoch serves the post-reset update.
	_, err = broker.Publish(ctx, ch, "after-reset", MapPublishOptions{Data: []byte(`"new"`)})
	require.NoError(t, err)
	streamRes, err := node.MapStreamRead(ctx, ch, MapReadStreamOptions{
		Filter: StreamFilter{Since: &fresh.Position, Limit: 100},
	})
	require.NoError(t, err)
	require.Equal(t, fresh.Position.Epoch, streamRes.Position.Epoch)
	require.NotEmpty(t, streamRes.Publications)
	require.Equal(t, "after-reset", streamRes.Publications[0].Key)

	// Cache/backend switch: replace the map broker with a fresh one holding
	// different state under the same channel name; reads must follow the
	// switched broker and the correct channel.
	broker2, err := NewMemoryMapBroker(node, MemoryMapBrokerConfig{})
	require.NoError(t, err)
	closeReplaced(node.mapBroker)
	node.SetMapBroker(broker2)

	_, err = broker2.Publish(ctx, ch, "switched-key", MapPublishOptions{Data: []byte(`"switched"`)})
	require.NoError(t, err)
	switched, err := node.MapStateRead(ctx, ch, MapReadStateOptions{Limit: -1})
	require.NoError(t, err)
	require.Len(t, switched.Publications, 1)
	require.Equal(t, "switched-key", switched.Publications[0].Key)
}

func task82KeyName(i int) string {
	return "k" + strconv.Itoa(i)
}
