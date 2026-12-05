package expiry

import (
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestScheduleAndDue(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("a", 10)
	q.Schedule("b", 20)
	require.Equal(t, int64(10), q.NextCheck())

	at, ok := q.Deadline("a")
	require.True(t, ok)
	require.Equal(t, int64(10), at)
	_, ok = q.Deadline("missing")
	require.False(t, ok)

	var due []string
	next := q.Due(15, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Equal(t, []string{"a"}, due)
	require.Equal(t, int64(20), next, "only a is due at 15")
	require.Equal(t, 1, q.Len())

	due = nil
	next = q.Due(20, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Equal(t, []string{"b"}, due)
	require.Zero(t, next)
	require.Zero(t, q.Len())
	require.Zero(t, q.NextCheck())
}

// Shortening a deadline must take effect immediately: the new earlier time is
// queued even though a later entry of the same key is already in the heap.
// This is the regression the handwritten queues had — a shortened retention
// period only fired when the original, later entry popped.
func TestScheduleShortensDeadline(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("ch", 100)
	q.Schedule("ch", 30)
	require.Equal(t, int64(30), q.NextCheck())

	var due []string
	q.Due(40, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Equal(t, []string{"ch"}, due, "shortened deadline fires at 30, not 100")
	require.Zero(t, q.Len(), "the live deadline is consumed")
	// The superseded heap entry (100) lingers until compaction; Compact drops
	// it and reports no pending work.
	require.Zero(t, q.Compact())
}

// Extending a deadline keeps the key alive until the new later time; the stale
// heap entry is skipped when it pops.
func TestScheduleExtendsDeadline(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("ch", 10)
	q.Schedule("ch", 100)
	require.Equal(t, int64(10), q.NextCheck())

	var due []string
	next := q.Due(50, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Empty(t, due, "the extended key is not due at 50")
	require.Equal(t, int64(100), next)
	require.Equal(t, 1, q.Len())

	next = q.Due(100, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Equal(t, []string{"ch"}, due)
	require.Zero(t, next)
}

// A pass that cannot consume a key leaves its deadline in place for the next
// pass (the map key-expiry phase-2 revalidation path).
func TestDueNotConsumed(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("k", 10)

	calls := 0
	next := q.Due(10, func(key string) bool {
		calls++
		return false
	})
	require.Equal(t, 1, calls)
	require.Equal(t, int64(10), next)
	at, ok := q.Deadline("k")
	require.True(t, ok)
	require.Equal(t, int64(10), at)

	next = q.Due(10, func(key string) bool { return true })
	require.Zero(t, next)
	require.Zero(t, q.Len())
}

func TestCancel(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("a", 10)
	q.Schedule("b", 20)
	q.Cancel("a")
	require.Equal(t, 1, q.Len())

	var due []string
	next := q.Due(20, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Equal(t, []string{"b"}, due, "the cancelled key never fires")
	require.Zero(t, next)
}

// Cancelling while an earlier entry is queued and re-scheduling another key
// must leave the earliest live deadline reachable: the cancelled entry is
// skipped and the stale entry of the rescheduled key re-queues at its later
// deadline.
func TestNextCheckAfterMixedOperations(t *testing.T) {
	t.Parallel()
	q := New()
	q.Schedule("a", 100)
	q.Schedule("b", 200)
	q.Schedule("a", 50) // shorten: an earlier entry joins the heap
	q.Cancel("a")
	q.Schedule("c", 150)

	// Drive a pass at 60: a's stale entries pop but are skipped (cancelled),
	// nothing live is due.
	var due []string
	q.Due(60, func(key string) bool {
		due = append(due, key)
		return true
	})
	require.Empty(t, due)
	// The cancelled key is gone; the two live keys keep their deadlines, so a
	// later pass reaches both at the right times.
	_, ok := q.Deadline("a")
	require.False(t, ok, "cancelled key has no deadline")
	bAt, _ := q.Deadline("b")
	require.Equal(t, int64(200), bAt)
	cAt, _ := q.Deadline("c")
	require.Equal(t, int64(150), cAt)

	// A pass at 150 fires c only; b survives until 200.
	q.Due(150, func(key string) bool {
		require.Equal(t, "c", key)
		return true
	})
	_, ok = q.Deadline("c")
	require.False(t, ok)
	_, ok = q.Deadline("b")
	require.True(t, ok, "b is not due before 200")
	q.Due(200, func(key string) bool {
		require.Equal(t, "b", key)
		return true
	})
	require.Zero(t, q.Len())
}

func TestCompaction(t *testing.T) {
	t.Parallel()
	q := New()
	// Re-schedule the same key 300 times, alternating a shorter and a longer
	// deadline: each shortening queues another heap entry against one live
	// deadline, so stale entries pile up past the compaction margin.
	for i := 0; i < 300; i++ {
		q.Schedule("k", int64(2000-i))
		q.Schedule("k", int64(3000+i))
	}
	live := q.Len()
	require.Equal(t, 1, live)
	require.Greater(t, q.HeapLen(), 2*live+100)
	q.Compact()
	require.Equal(t, 1, q.HeapLen())

	finalDeadline, ok := q.Deadline("k")
	require.True(t, ok)
	require.Equal(t, int64(3299), finalDeadline)
	require.Equal(t, finalDeadline, q.NextCheck())

	// No spurious expiry before the deadline.
	next := q.Due(finalDeadline-1, func(string) bool {
		t.Fatal("key not due yet")
		return true
	})
	require.Equal(t, finalDeadline, next)

	// It fires exactly at the deadline.
	fired := false
	next = q.Due(finalDeadline, func(string) bool {
		fired = true
		return true
	})
	require.True(t, fired)
	require.Zero(t, next)
}

func TestEveryStopsOnClose(t *testing.T) {
	t.Parallel()
	closeCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		Every(time.Millisecond, closeCh, func() {})
		close(done)
	}()
	close(closeCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Every did not stop after closeCh")
	}
}

// DueKeys must snapshot every live due key without mutating the queue, skip
// cancelled and superseded entries, and stop at the first deadline past now.
func TestDueKeys(t *testing.T) {
	t.Parallel()
	q := New()
	// Build a non-trivial heap through interleaved schedules.
	q.Schedule("a", 10)
	q.Schedule("b", 20)
	q.Schedule("c", 30)
	q.Schedule("d", 40)
	// A stale entry: b's deadline moves later, its 20 entry stays in the heap.
	q.Schedule("b", 25)
	// A cancelled key leaves a stale entry too.
	q.Schedule("e", 15)
	q.Cancel("e")

	var got []string
	got = q.DueKeys(30, got)
	sort.Strings(got)
	// a(10), b(25 live), c(30) are due; d(40) is not; e is cancelled; b's
	// stale 20 entry must not double-report it.
	require.Equal(t, []string{"a", "b", "c"}, got)

	// The snapshot is non-destructive: all live deadlines remain.
	for _, k := range []string{"a", "b", "c", "d"} {
		_, ok := q.Deadline(k)
		require.True(t, ok, k)
	}
	require.Equal(t, 4, q.Len())

	// Nothing due before the earliest deadline.
	require.Empty(t, q.DueKeys(5, nil))

	// After the owner consumes a and c, a later snapshot reports only b and d.
	q.Cancel("a")
	q.Cancel("c")
	got = q.DueKeys(40, nil)
	sort.Strings(got)
	require.Equal(t, []string{"b", "d"}, got)
}
