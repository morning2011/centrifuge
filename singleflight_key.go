package centrifuge

import (
	"strconv"
	"strings"
)

// Single-flight read keys.
//
// Node.History, Node.MapStateRead and Node.MapStreamRead coalesce concurrent
// identical requests through package-level singleflight.Group instances. A
// group's key must be an injective serialization of the request: equal
// requests must share a key (so concurrent identical reads merge), and
// different requests must never share one (so one channel's result can never
// be delivered to another channel's request).
//
// The previous keys concatenated the channel name and the string request
// parameters (epoch, cursor, map key, ...) with literal separators such as
// "," and ":". Channel names and those parameter strings are arbitrary, so a
// value could contain the very separator sequence the encoding used:
//
//   - history: channel "c,offset:1,epoch:e" with no Since serialized to the
//     same key as channel "c" with Since{Offset: 1, Epoch: "e"};
//   - map state: channel "" with cursor ",cursor:" serialized to the same key
//     as channel ",cursor:" with an empty cursor.
//
// A collision made the single-flight leader's result (and its channel) serve
// the other request. The encoders below remove the ambiguity structurally:
//
//   - every variable-length string field is escaped byte-wise with %XX for
//     every byte outside the RFC 3986 unreserved set, so an encoded value can
//     never contain a structural separator (',', ':') or the escape marker;
//   - numbers and booleans use their canonical decimal / "true"/"false" forms;
//   - pointer positions carry an explicit presence marker (and the fields that
//     follow are only written when the pointer is non-nil), so a nil position
//     never serializes like a zero-valued one;
//   - fields are always written in one fixed order.
//
// The resulting string is only used as a singleflight map key and is never
// parsed back, but the escaped form keeps ordinary channel names and simple
// epochs/cursors human-readable (e.g. "ch1", "cursor:abc").

// sfKeyHex is the uppercase hex alphabet used by appendSFKeyString.
const sfKeyHex = "0123456789ABCDEF"

// appendSFKeyString appends an injective, separator-safe encoding of s to b.
// Bytes that are not ASCII letters, digits or one of "-._~" are emitted as
// %XX (uppercase hex). The encoding is one-to-one: percent itself is escaped
// (% -> %25), so two different strings can never produce the same bytes.
func appendSFKeyString(b *strings.Builder, s string) {
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z':
			b.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c)
		case c >= '0' && c <= '9':
			b.WriteByte(c)
		case c == '-' || c == '.' || c == '_' || c == '~':
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(sfKeyHex[c>>4])
			b.WriteByte(sfKeyHex[c&0x0f])
		}
	}
}

// appendSFPosition appends the offset/epoch pair of a StreamPosition. The
// presence of the pointer is encoded by the caller; this writes the fixed
// offset and the escaped epoch in the canonical field order.
func appendSFPosition(b *strings.Builder, p *StreamPosition, offsetTag, epochTag string) {
	b.WriteString(offsetTag)
	b.WriteString(strconv.FormatUint(p.Offset, 10))
	b.WriteString(epochTag)
	appendSFKeyString(b, p.Epoch)
}

// historySingleFlightKey builds the single-flight key for a Node.History read.
// It covers every HistoryOptions field that defines the read: the channel,
// the optional Since position (presence, offset and epoch), the limit, the
// direction and both meta-TTL overrides (a read applies the meta TTL, so two
// requests with different TTLs are different reads and must not merge).
func historySingleFlightKey(ch string, opts HistoryOptions) string {
	var b strings.Builder
	b.Grow(len(ch) + 64)
	b.WriteString("history,ch:")
	appendSFKeyString(&b, ch)
	b.WriteString(",since:")
	if opts.Filter.Since == nil {
		b.WriteByte('0')
	} else {
		b.WriteByte('1')
		appendSFPosition(&b, opts.Filter.Since, ",offset:", ",epoch:")
	}
	b.WriteString(",limit:")
	b.WriteString(strconv.Itoa(opts.Filter.Limit))
	b.WriteString(",reverse:")
	b.WriteString(strconv.FormatBool(opts.Filter.Reverse))
	// Durations are encoded as canonical int64 nanoseconds rather than
	// Duration.String: the integer form is an unambiguous bijection for the
	// underlying value and avoids any formatting ambiguity.
	b.WriteString(",meta_ttl_ns:")
	b.WriteString(strconv.FormatInt(int64(opts.MetaTTL), 10))
	b.WriteString(",meta_ttl_initial_ns:")
	b.WriteString(strconv.FormatInt(int64(opts.MetaTTLInitial), 10))
	return b.String()
}

// mapStateKey builds the single-flight key for a Node.MapStateRead call. It
// covers every MapReadStateOptions field: channel, pagination cursor, limit,
// single-key lookup, sort direction, cached-read flag and the optional
// revision position used to validate the epoch.
func (n *Node) mapStateKey(ch string, opts MapReadStateOptions) string {
	var b strings.Builder
	b.Grow(len(ch) + len(opts.Cursor) + len(opts.Key) + 64)
	appendSFKeyString(&b, ch)
	b.WriteString(",cursor:")
	appendSFKeyString(&b, opts.Cursor)
	b.WriteString(",limit:")
	b.WriteString(strconv.Itoa(opts.Limit))
	b.WriteString(",key:")
	appendSFKeyString(&b, opts.Key)
	if opts.Asc {
		b.WriteString(",asc:1")
	}
	if opts.AllowCached {
		b.WriteString(",cached:1")
	}
	if opts.Revision != nil {
		appendSFPosition(&b, opts.Revision, ",rev_offset:", ",rev_epoch:")
	}
	return b.String()
}

// mapStreamKey builds the single-flight key for a Node.MapStreamRead call. It
// covers every MapReadStreamOptions field: channel, the optional Since
// position, limit, direction and the cached-read flag. AllowCached is part of
// the request even though the in-memory broker ignores it: a broker that
// serves cached/replica reads must not share a strong-consistency read's
// result with a cached one (and vice versa).
func (n *Node) mapStreamKey(ch string, opts MapReadStreamOptions) string {
	var b strings.Builder
	b.Grow(len(ch) + 64)
	appendSFKeyString(&b, ch)
	if opts.Filter.Since != nil {
		appendSFPosition(&b, opts.Filter.Since, ",since_offset:", ",since_epoch:")
	}
	b.WriteString(",limit:")
	b.WriteString(strconv.Itoa(opts.Filter.Limit))
	b.WriteString(",reverse:")
	b.WriteString(strconv.FormatBool(opts.Filter.Reverse))
	if opts.AllowCached {
		b.WriteString(",cached:1")
	}
	return b.String()
}
