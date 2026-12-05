// Package expiry provides the deadline scheduling the in-memory brokers use to
// expire channel streams, remove channel meta and expire individual map keys.
//
// A Queue keeps one deadline per key. Scheduling a key again replaces its
// deadline: shortening it makes the key expire at the new earlier time even if
// a later deadline was queued before — reads must follow the retention period
// currently in effect. Superseded heap entries are skipped when they are
// popped, and Compact rebuilds the heap once they outnumber live deadlines.
//
// Queue is not safe for concurrent use on its own: callers hold the lock of the
// hub or shard that owns it. The same queue may use any monotonic deadline
// unit (Unix seconds or milliseconds), as long as every caller passes the same
// one.
package expiry

import (
	"container/heap"
	"time"

	"github.com/centrifugal/centrifuge/internal/priority"
)

// Queue schedules string keys at int64 deadlines. The zero value is not
// usable, create one with New.
type Queue struct {
	heap     priority.Queue
	deadline map[string]int64
	// nextCheck is the earliest deadline to wake up for, zero when the queue
	// has no live entry.
	nextCheck int64
}

// New creates an empty Queue.
func New() *Queue {
	return &Queue{
		heap:     priority.MakeQueue(),
		deadline: make(map[string]int64),
	}
}

// Len returns the number of live deadlines. The underlying heap may hold
// additional superseded entries.
func (q *Queue) Len() int {
	return len(q.deadline)
}

// HeapLen returns the current size of the underlying heap, including stale
// entries waiting to be skipped.
func (q *Queue) HeapLen() int {
	return q.heap.Len()
}

// NextCheck returns the next time a cleanup pass may have work, zero when
// nothing is scheduled. It is a conservative lower bound: it ratchets down
// immediately when a deadline is shortened, but extending a key whose heap
// entry is already at the root does not move it up — the stale root is
// skipped by Due and the extended key still fires at its later deadline.
func (q *Queue) NextCheck() int64 {
	return q.nextCheck
}

// Deadline returns the deadline of key and true, or zero and false when the
// key is not scheduled.
func (q *Queue) Deadline(key string) (int64, bool) {
	at, ok := q.deadline[key]
	return at, ok
}

// DueKeys appends the live keys whose deadline is not after now to dst and
// returns it, without mutating the queue. Cancelled keys and duplicate stale
// entries of the same key are skipped, so each key appears at most once. It
// lets an owner collect expiry candidates in one locked phase and act on them
// later, consuming each with Cancel (or re-arming it with Schedule): the
// candidates keep their place in the heap meanwhile, so no entry has to be
// popped and pushed back around the action phase.
//
// The heap slice is only level-ordered (not globally sorted), so it is scanned
// in full. A key is due when its current deadline — the deadline map is the
// source of truth, and a reschedule may have moved it past the heap entry's
// priority — has passed.
func (q *Queue) DueKeys(now int64, dst []string) []string {
	// One dedup map bounds the scan at O(heap size) even when repeated
	// reschedules left many stale entries of the same keys.
	seen := make(map[string]struct{}, len(q.deadline))
	for _, item := range q.heap {
		if item.Priority > now {
			continue
		}
		key := item.Value
		current, ok := q.deadline[key]
		if !ok || current > now {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		dst = append(dst, key)
	}
	return dst
}

// Schedule sets the deadline of key to at. Unlike a plain update of the
// deadline map, an at earlier than the deadline queued before also enters the
// heap: otherwise a shortened retention period would only take effect once the
// old, later entry popped. A later at merely replaces the deadline, its old
// heap entry being skipped when popped.
func (q *Queue) Schedule(key string, at int64) {
	if prev, ok := q.deadline[key]; !ok || at < prev {
		heap.Push(&q.heap, &priority.Item{Value: key, Priority: at})
	}
	q.deadline[key] = at
	if q.nextCheck == 0 || at < q.nextCheck {
		q.nextCheck = at
	}
}

// Cancel drops the deadline of key. Its heap entry, if any, is skipped when it
// pops.
func (q *Queue) Cancel(key string) {
	delete(q.deadline, key)
}

// Due runs onDue for every key whose deadline is not after now. A key whose
// deadline was superseded by a later Schedule is left for its later pass.
// When onDue returns true the deadline is consumed; when it returns false the
// key stays scheduled at the same deadline and is reported again on the next
// Due. It returns the earliest pending deadline known to the heap, zero when
// none remains.
func (q *Queue) Due(now int64, onDue func(key string) (consume bool)) int64 {
	// Entries the owner could not consume are held back until the scan ends:
	// pushing one straight back would leave it at the root with the same
	// deadline and the scan would never advance. The scan stops at the first
	// entry past now, so its cost is the number of due entries rather than the
	// heap size.
	var requeue []*priority.Item
	for q.heap.Len() > 0 {
		item := heap.Pop(&q.heap).(*priority.Item)
		at := item.Priority
		if at > now {
			heap.Push(&q.heap, item)
			break
		}
		key := item.Value
		current, ok := q.deadline[key]
		if !ok {
			// Cancelled, or a stale entry of a rescheduled key.
			continue
		}
		if current > at {
			// The deadline moved later: reuse the popped item at the new time
			// instead of allocating another one.
			item.Priority = current
			heap.Push(&q.heap, item)
			continue
		}
		if onDue(key) {
			delete(q.deadline, key)
		} else {
			// Reuse the popped item; its priority already equals current.
			requeue = append(requeue, item)
		}
	}
	for _, item := range requeue {
		if _, ok := q.deadline[item.Value]; ok {
			heap.Push(&q.heap, item)
		}
	}
	if q.heap.Len() > 0 {
		// A conservative lower bound: a re-queued later deadline may sit at the
		// root ahead of another key's earlier one. Schedule ratchets this down
		// on every shortening, so a pass is at most woken slightly early — the
		// stale root is skipped and the real deadline still fires on time.
		q.nextCheck = q.heap[0].Priority
	} else {
		q.nextCheck = 0
	}
	return q.nextCheck
}

// Compact rebuilds the heap from the live deadlines when stale entries
// outnumber live ones beyond the tolerated margin. Repeated reschedules of the
// same key leave superseded heap entries behind; this bounds their growth. It
// also reclaims a heap whose live deadlines are all gone.
func (q *Queue) Compact() int64 {
	live := len(q.deadline)
	if q.heap.Len() > 2*live+100 || (live == 0 && q.heap.Len() > 0) {
		q.heap = priority.MakeQueue()
		for key, at := range q.deadline {
			heap.Push(&q.heap, &priority.Item{Value: key, Priority: at})
		}
		if q.heap.Len() > 0 {
			q.nextCheck = q.heap[0].Priority
		} else {
			q.nextCheck = 0
		}
	}
	return q.nextCheck
}

// Every runs fn once per interval until closeCh is closed. It is the common
// ticker of the memory broker cleanup loops: the queues decide on their own
// next-check whether the tick has work, so a stretched tick only delays
// expiration.
func Every(interval time.Duration, closeCh chan struct{}, fn func()) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
		case <-closeCh:
			return
		}
		fn()
		timer.Reset(interval)
	}
}
