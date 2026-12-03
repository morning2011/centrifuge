package centrifuge

import "strconv"

// map_state_index.go provides the incremental order index used by the
// in-memory MapBroker's ReadState pagination.
//
// The previous implementation kept a cached []string of all keys and rebuilt
// and sorted it on every ReadState whose dirty flag was set — and every
// Publish/Remove set that flag, including a value-only update of an existing
// key whose position in the order did not change. A page read therefore paid
// O(n log n) sorting cost while holding the hub read lock, which blocked
// writes to every channel.
//
// mapStateIndex maintains the order incrementally in a randomized treap:
// Set/Delete and cursor seeks are expected O(log n), and fetching a page is
// O(log n + page size). A value-only update with the same score does not
// touch the tree at all. The wire cursor format and the strict boundary
// semantics of the previous sort-based cursor helpers are preserved exactly
// (see page and parseMapStateCursor).
//
// The index is not internally synchronized: the mapHub lock serializes all
// access (mutations under mapHub.Lock, pagination traversals under
// mapHub.RLock, where the tree is read-only).

// mapOrderBoundary is a cursor position in the canonical order of a map
// channel. For ordered channels it is the (score, key) tuple; for unordered
// channels only key is meaningful.
type mapOrderBoundary struct {
	score int64
	key   string
}

// mapOrderNode is a node of the treap. The BST order is the canonical order
// defined by mapStateIndex.ordered:
//
//	unordered: key ascending (lexicographic bytes);
//	ordered:   (score ascending, key ascending).
//
// Pagination walks this order forward for Asc/unordered reads and backward
// for the default ordered direction (score descending, key descending),
// which is exactly the reverse of the canonical order including the
// key tie-break direction.
type mapOrderNode struct {
	key   string
	score int64
	prio  uint64
	left  *mapOrderNode
	right *mapOrderNode
}

// mapStateIndex is the incremental ordered index of one map channel.
type mapStateIndex struct {
	root    *mapOrderNode
	byKey   map[string]*mapOrderNode
	size    int
	ordered bool
	seed    uint64
}

// newMapStateIndex creates an empty index.
func newMapStateIndex(ordered bool) *mapStateIndex {
	return &mapStateIndex{
		byKey:   make(map[string]*mapOrderNode),
		ordered: ordered,
		// Fixed seed: priorities are a keyed hash, so balance is reproducible
		// and does not depend on a shared random source.
		seed: 0x9e3779b97f4a7c15,
	}
}

// Len returns the number of indexed keys.
func (idx *mapStateIndex) Len() int {
	return idx.size
}

// orderPriority derives a uniform treap priority from the key and the index
// seed using FNV-style mixing followed by splitmix64 finalization.
func orderPriority(seed uint64, key string) uint64 {
	h := seed
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= 0x100000001b3
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// compare reports the canonical order of node n against boundary b:
// -1 if n is before b, 0 if equal, +1 if after b.
func (idx *mapStateIndex) compare(n *mapOrderNode, b *mapOrderBoundary) int {
	if idx.ordered {
		if n.score != b.score {
			if n.score < b.score {
				return -1
			}
			return 1
		}
		if n.key == b.key {
			return 0
		}
		if n.key < b.key {
			return -1
		}
		return 1
	}
	if n.key == b.key {
		return 0
	}
	if n.key < b.key {
		return -1
	}
	return 1
}

// compareNodes reports canonical order between two tree nodes.
func (idx *mapStateIndex) compareNodes(a, b *mapOrderNode) int {
	if idx.ordered {
		if a.score != b.score {
			if a.score < b.score {
				return -1
			}
			return 1
		}
	}
	if a.key == b.key {
		return 0
	}
	if a.key < b.key {
		return -1
	}
	return 1
}

func boundaryOf(n *mapOrderNode) mapOrderBoundary {
	return mapOrderBoundary{score: n.score, key: n.key}
}

func rotateOrderRight(n *mapOrderNode) *mapOrderNode {
	r := n.left
	n.left = r.right
	r.right = n
	return r
}

func rotateOrderLeft(n *mapOrderNode) *mapOrderNode {
	r := n.right
	n.right = r.left
	r.left = n
	return r
}

// insertOrderNode inserts n into the treap rooted at root, preserving the
// heap property on priorities via rotations.
func insertOrderNode(root, n *mapOrderNode, idx *mapStateIndex) *mapOrderNode {
	if root == nil {
		return n
	}
	if idx.compareNodes(n, root) < 0 {
		root.left = insertOrderNode(root.left, n, idx)
		if root.left.prio > root.prio {
			root = rotateOrderRight(root)
		}
	} else {
		root.right = insertOrderNode(root.right, n, idx)
		if root.right.prio > root.prio {
			root = rotateOrderLeft(root)
		}
	}
	return root
}

// mergeOrderTrees merges two treaps where every key in a precedes every key
// in b in canonical order.
func mergeOrderTrees(a, b *mapOrderNode) *mapOrderNode {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.prio > b.prio {
		a.right = mergeOrderTrees(a.right, b)
		return a
	}
	b.left = mergeOrderTrees(a, b.left)
	return b
}

// deleteOrderBoundary removes the node matching b from the treap.
func deleteOrderBoundary(root *mapOrderNode, b *mapOrderBoundary, idx *mapStateIndex) *mapOrderNode {
	if root == nil {
		return nil
	}
	switch idx.compare(root, b) {
	case 0:
		return mergeOrderTrees(root.left, root.right)
	case -1:
		root.right = deleteOrderBoundary(root.right, b, idx)
	default:
		root.left = deleteOrderBoundary(root.left, b, idx)
	}
	return root
}

// Set inserts key with score or moves an existing key to its new order
// position. When the key already exists with the same score its order
// position is unchanged and the tree is not touched — this is the common
// value-only update of a large channel.
func (idx *mapStateIndex) Set(key string, score int64) {
	if n, ok := idx.byKey[key]; ok {
		if !idx.ordered || n.score == score {
			// Unordered order depends on the key only; an ordered key whose
			// score did not change keeps its position.
			return
		}
		b := boundaryOf(n)
		idx.root = deleteOrderBoundary(idx.root, &b, idx)
		n.score = score
		n.left = nil
		n.right = nil
		idx.root = insertOrderNode(idx.root, n, idx)
		return
	}
	n := &mapOrderNode{
		key:   key,
		score: score,
		prio:  orderPriority(idx.seed, key),
	}
	idx.byKey[key] = n
	idx.root = insertOrderNode(idx.root, n, idx)
	idx.size++
}

// Delete removes key from the index. It is a no-op when the key is absent.
func (idx *mapStateIndex) Delete(key string) {
	n, ok := idx.byKey[key]
	if !ok {
		return
	}
	b := boundaryOf(n)
	idx.root = deleteOrderBoundary(idx.root, &b, idx)
	delete(idx.byKey, key)
	idx.size--
}

// SetOrdered switches the comparator between key-only (unordered) and
// (score, key) (ordered). The memory broker only flips a channel from
// unordered to ordered when resolved options change; the tree is rebuilt
// once from its current nodes.
func (idx *mapStateIndex) SetOrdered(ordered bool) {
	if idx.ordered == ordered {
		return
	}
	idx.ordered = ordered
	nodes := make([]*mapOrderNode, 0, idx.size)
	var collect func(n *mapOrderNode)
	collect = func(n *mapOrderNode) {
		if n == nil {
			return
		}
		collect(n.left)
		nodes = append(nodes, n)
		collect(n.right)
	}
	collect(idx.root)
	idx.root = nil
	for _, n := range nodes {
		n.left = nil
		n.right = nil
		idx.root = insertOrderNode(idx.root, n, idx)
	}
}

// parseMapStateCursor decodes a wire pagination cursor into a boundary.
// It mirrors parseOrderedCursor plus the historical ParseInt error
// handling (a missing/invalid score parses as 0).
func parseMapStateCursor(cursor string, ordered bool) mapOrderBoundary {
	if !ordered {
		return mapOrderBoundary{key: cursor}
	}
	scoreStr, key := parseOrderedCursor(cursor)
	score, _ := strconv.ParseInt(scoreStr, 10, 64)
	return mapOrderBoundary{score: score, key: key}
}

// page collects one pagination page.
//
//	asc=true  walks canonical order forward and returns entries strictly
//	          after b (b == nil: from the first). This serves unordered
//	          (key ascending) and ordered Asc=true reads.
//	asc=false walks canonical order backward and returns entries strictly
//	          before b in canonical order — the continuation after a
//	          default (score DESC, key DESC) cursor. b == nil starts at the
//	          last canonical node (the highest score/key).
//
// limit > 0 caps the page; limit < 0 returns every remaining key. The
// returned last boundary is the final key of the page (used to encode the
// next cursor). hasMore reports that at least one more key follows the
// page in the traversal, so the broker only emits a cursor then — matching
// the previous slice-based pagination.
func (idx *mapStateIndex) page(asc bool, b *mapOrderBoundary, limit int) (keys []string, last *mapOrderBoundary, hasMore bool) {
	var nodes []*mapOrderNode
	if limit < 0 {
		nodes = idx.collectAll(asc, b)
	} else {
		// Collect one extra node to decide whether another page exists.
		nodes = idx.collect(asc, b, limit+1)
		if len(nodes) > limit {
			hasMore = true
			nodes = nodes[:limit]
		}
	}
	keys = make([]string, len(nodes))
	for i, n := range nodes {
		keys[i] = n.key
		if i == len(nodes)-1 {
			boundary := boundaryOf(n)
			last = &boundary
		}
	}
	return keys, last, hasMore
}

// collectAll returns all nodes after the boundary in the requested direction.
func (idx *mapStateIndex) collectAll(asc bool, b *mapOrderBoundary) []*mapOrderNode {
	if asc {
		return idx.collectAsc(b, -1)
	}
	return idx.collectDesc(b, -1)
}

// collect collects at most max nodes (max >= 1) after the boundary in the
// requested direction using an explicit stack, so traversal cost is
// O(max + expected tree height) and no recursion is used for paging.
func (idx *mapStateIndex) collect(asc bool, b *mapOrderBoundary, max int) []*mapOrderNode {
	if asc {
		return idx.collectAsc(b, max)
	}
	return idx.collectDesc(b, max)
}

// collectAsc is the stack-based canonical in-order walk with strict
// boundary skipping.
func (idx *mapStateIndex) collectAsc(b *mapOrderBoundary, max int) []*mapOrderNode {
	var out []*mapOrderNode
	var stack []*mapOrderNode
	cur := idx.root
	for cur != nil || len(stack) > 0 {
		for cur != nil {
			if b != nil && idx.compare(cur, b) <= 0 {
				// cur and its left subtree are at or before the cursor.
				cur = cur.right
			} else {
				stack = append(stack, cur)
				cur = cur.left
			}
		}
		if len(stack) == 0 {
			break
		}
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		out = append(out, n)
		if max >= 0 && len(out) >= max {
			break
		}
		cur = n.right
	}
	return out
}

// collectDesc is the stack-based reverse in-order walk with strict
// boundary skipping for descending pagination.
func (idx *mapStateIndex) collectDesc(b *mapOrderBoundary, max int) []*mapOrderNode {
	var out []*mapOrderNode
	var stack []*mapOrderNode
	cur := idx.root
	for cur != nil || len(stack) > 0 {
		for cur != nil {
			if b != nil && idx.compare(cur, b) >= 0 {
				// cur and its right (larger) subtree are at or after the
				// cursor in canonical order; descending pages want strictly
				// smaller tuples.
				cur = cur.left
			} else {
				stack = append(stack, cur)
				cur = cur.right
			}
		}
		if len(stack) == 0 {
			break
		}
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		out = append(out, n)
		if max >= 0 && len(out) >= max {
			break
		}
		cur = n.left
	}
	return out
}

// snapshotKeys returns all keys in the requested direction. Used by tests
// and diagnostics.
func (idx *mapStateIndex) snapshotKeys(asc bool) []string {
	nodes := idx.collectAll(asc, nil)
	keys := make([]string, len(nodes))
	for i, n := range nodes {
		keys[i] = n.key
	}
	return keys
}

// maxDepth returns the maximum root-to-node depth (1 for the root). Used by
// tests to verify the treap stays balanced.
func (idx *mapStateIndex) maxDepth() int {
	var depth func(n *mapOrderNode) int
	depth = func(n *mapOrderNode) int {
		if n == nil {
			return 0
		}
		l := depth(n.left)
		r := depth(n.right)
		if l > r {
			return l + 1
		}
		return r + 1
	}
	return depth(idx.root)
}
