package protocol

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
)

// The protocol's CBOR is written and read by code protogen generates for
// each type, over the encoder and decoder here. They write what the core's
// serde and cbor4ii write: definite-length items with the shortest integer
// heads, floats in eight bytes, maps of a struct's fields in the order the
// schema lists them, and maps of data with their keys in byte order. They
// read whatever the core reads.

// RawValue is one CBOR data item kept in its encoding, such as an event's
// data as the core wrote it. A nil RawValue is absent.
type RawValue []byte

// Major types of CBOR's initial byte.
const (
	majorUint   = 0
	majorNegint = 1
	majorBytes  = 2
	majorText   = 3
	majorArray  = 4
	majorMap    = 5
	majorTag    = 6
	majorSimple = 7
)

// Simple values and the break code.
const (
	simpleFalse     = 0xf4
	simpleTrue      = 0xf5
	simpleNull      = 0xf6
	simpleUndefined = 0xf7
	codeBreak       = 0xff
)

// encoder appends CBOR to buf, sorting map keys in keys. The first error
// stops it, and later writes do nothing.
type encoder struct {
	buf  []byte
	err  error
	keys []string
}

func (e *encoder) head(major byte, n uint64) {
	m := major << 5
	switch {
	case n < 24:
		e.buf = append(e.buf, m|byte(n))
	case n <= math.MaxUint8:
		e.buf = append(e.buf, m|24, byte(n))
	case n <= math.MaxUint16:
		e.buf = append(e.buf, m|25, byte(n>>8), byte(n))
	case n <= math.MaxUint32:
		e.buf = append(e.buf, m|26, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	default:
		e.buf = append(e.buf, m|27, byte(n>>56), byte(n>>48), byte(n>>40), byte(n>>32), byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
}

func (e *encoder) uint(n uint64) { e.head(majorUint, n) }

func (e *encoder) int(n int64) {
	if n < 0 {
		e.head(majorNegint, uint64(-(n + 1)))
		return
	}
	e.head(majorUint, uint64(n))
}

func (e *encoder) float(f float64) {
	bits := math.Float64bits(f)
	e.buf = append(e.buf, 0xfb, byte(bits>>56), byte(bits>>48), byte(bits>>40), byte(bits>>32), byte(bits>>24), byte(bits>>16), byte(bits>>8), byte(bits))
}

// time writes a time of Unix milliseconds as a tag 1 time, epoch seconds:
// whole seconds as an integer, others as a float, as the core writes one.
func (e *encoder) time(millis int64) {
	e.head(majorTag, 1)
	if millis%1000 == 0 {
		e.int(millis / 1000)
	} else {
		e.float(float64(millis) / 1000)
	}
}

func (e *encoder) bool(b bool) {
	if b {
		e.buf = append(e.buf, simpleTrue)
		return
	}
	e.buf = append(e.buf, simpleFalse)
}

func (e *encoder) null() { e.buf = append(e.buf, simpleNull) }

func (e *encoder) text(s string) {
	e.head(majorText, uint64(len(s)))
	e.buf = append(e.buf, s...)
}

func (e *encoder) bytes(b []byte) {
	e.head(majorBytes, uint64(len(b)))
	e.buf = append(e.buf, b...)
}

func (e *encoder) mapHeader(n int) { e.head(majorMap, uint64(n)) }

func (e *encoder) arrayHeader(n int) { e.head(majorArray, uint64(n)) }

// indefiniteMap starts a map of unknown length, which serde writes for a
// struct that flattens a field. brk ends it.
func (e *encoder) indefiniteMap() { e.buf = append(e.buf, majorMap<<5|31) }

func (e *encoder) brk() { e.buf = append(e.buf, codeBreak) }

// raw writes an encoded item, null for an empty one.
func (e *encoder) raw(value RawValue) {
	if len(value) == 0 {
		e.null()
		return
	}
	e.buf = append(e.buf, value...)
}

func (e *encoder) fail(err error) {
	if e.err == nil {
		e.err = err
	}
}

// stringMap writes a map of strings with its keys in byte order, as
// serde writes a BTreeMap.
func (e *encoder) stringMap(m map[string]string) {
	e.mapHeader(len(m))
	keys, mark := sortedKeys(e, m)
	for _, key := range keys {
		e.text(key)
		e.text(m[key])
	}
	e.releaseKeys(mark)
}

// anyMap writes a map of values with its keys in byte order.
func (e *encoder) anyMap(m map[string]any) {
	e.mapHeader(len(m))
	keys, mark := sortedKeys(e, m)
	for _, key := range keys {
		e.text(key)
		e.any(m[key])
	}
	e.releaseKeys(mark)
}

// any writes a value of a type the protocol holds in an interface: nil,
// booleans, numbers, strings, byte strings, lists and maps of them, and
// protocol types.
func (e *encoder) any(value any) {
	switch value := value.(type) {
	case nil:
		e.null()
	case bool:
		e.bool(value)
	case string:
		e.text(value)
	case []byte:
		e.bytes(value)
	case Payload:
		e.bytes(value)
	case EncodedValue:
		e.bytes(value)
	case RawValue:
		e.raw(value)
	case Timestamp:
		e.time(int64(value))
	case int:
		e.int(int64(value))
	case int8:
		e.int(int64(value))
	case int16:
		e.int(int64(value))
	case int32:
		e.int(int64(value))
	case int64:
		e.int(value)
	case uint:
		e.uint(uint64(value))
	case uint8:
		e.uint(uint64(value))
	case uint16:
		e.uint(uint64(value))
	case uint32:
		e.uint(uint64(value))
	case uint64:
		e.uint(value)
	case float32:
		e.float(float64(value))
	case float64:
		e.float(value)
	case map[string]any:
		e.anyMap(value)
	case []any:
		e.arrayHeader(len(value))
		for _, item := range value {
			e.any(item)
		}
	case map[string]string:
		e.stringMap(value)
	case []string:
		e.arrayHeader(len(value))
		for _, item := range value {
			e.text(item)
		}
	default:
		if !encodeGenerated(e, value) {
			e.fail(fmt.Errorf("protocol: cannot encode a value of type %T", value))
		}
	}
}

// sortedKeys returns a map's keys in byte order, held in the encoder's
// scratch keys from mark until releaseKeys(mark), so maps nested in it sort
// theirs after them.
func sortedKeys[V any](e *encoder, m map[string]V) (keys []string, mark int) {
	mark = len(e.keys)
	for key := range m {
		e.keys = append(e.keys, key)
	}
	keys = e.keys[mark:]
	slices.Sort(keys)
	return keys, mark
}

// releaseKeys drops the scratch keys from mark on.
func (e *encoder) releaseKeys(mark int) {
	clear(e.keys[mark:])
	e.keys = e.keys[:mark]
}

// decoder reads CBOR from data. The first error stops it: later reads
// return zero values, and more reports no more entries.
type decoder struct {
	data  []byte
	pos   int
	depth int
	err   error
}

// errTruncated is the error of data that ends inside an item.
var errTruncated = errors.New("protocol: unexpected end of CBOR data")

func (d *decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
}

func (d *decoder) failf(format string, args ...any) {
	d.fail(fmt.Errorf("protocol: "+format, args...))
}

// head reads an item's initial byte and argument. indefinite reports the
// additional information 31.
func (d *decoder) head() (major byte, arg uint64, indefinite bool) {
	if d.err != nil {
		return 0, 0, false
	}
	if d.pos >= len(d.data) {
		d.fail(errTruncated)
		return 0, 0, false
	}
	initial := d.data[d.pos]
	d.pos++
	major, info := initial>>5, initial&0x1f
	switch {
	case info < 24:
		return major, uint64(info), false
	case info <= 27:
		size := 1 << (info - 24)
		if len(d.data)-d.pos < size {
			d.fail(errTruncated)
			return 0, 0, false
		}
		for _, b := range d.data[d.pos : d.pos+size] {
			arg = arg<<8 | uint64(b)
		}
		d.pos += size
		return major, arg, false
	case info == 31 && major >= majorBytes && major <= majorMap:
		return major, 0, true
	case info == 31 && major == majorSimple:
		d.failf("unexpected break at offset %d", d.pos-1)
		return 0, 0, false
	}
	d.failf("invalid CBOR initial byte 0x%02x at offset %d", initial, d.pos-1)
	return 0, 0, false
}

// peek returns the next item's initial byte, or 0 at the end of the data.
func (d *decoder) peek() byte {
	if d.err != nil || d.pos >= len(d.data) {
		return 0
	}
	return d.data[d.pos]
}

// enter counts a level of nesting and fails past maxNestedLevels.
func (d *decoder) enter() bool {
	d.depth++
	if d.depth > maxNestedLevels {
		d.failf("exceeded max nested level %d", maxNestedLevels)
		return false
	}
	return true
}

// leave ends a level of nesting.
func (d *decoder) leave() { d.depth-- }

// null consumes a null or undefined and reports whether it read one.
func (d *decoder) null() bool {
	if b := d.peek(); b == simpleNull || b == simpleUndefined {
		d.pos++
		return true
	}
	return false
}

// mapHeader reads a map's head and enters it. It returns its length, or -1
// for a map of unknown length, and false for a null. more iterates the
// map's entries.
func (d *decoder) mapHeader() (int, bool) {
	if d.null() || d.err != nil {
		return 0, false
	}
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil {
		return 0, false
	}
	if major != majorMap {
		d.pos = start
		d.failf("expected a map, got %s", d.describe())
		return 0, false
	}
	if !d.enter() {
		return 0, false
	}
	if indefinite {
		return -1, true
	}
	if n > uint64(len(d.data)-d.pos) {
		d.fail(errTruncated)
		return 0, false
	}
	return int(n), true
}

// arrayHeader reads an array's head and enters it, as mapHeader does a map.
func (d *decoder) arrayHeader() (int, bool) {
	if d.null() || d.err != nil {
		return 0, false
	}
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil {
		return 0, false
	}
	if major != majorArray {
		d.pos = start
		d.failf("expected an array, got %s", d.describe())
		return 0, false
	}
	if !d.enter() {
		return 0, false
	}
	if indefinite {
		return -1, true
	}
	if n > uint64(len(d.data)-d.pos) {
		d.fail(errTruncated)
		return 0, false
	}
	return int(n), true
}

// more reports whether a map or array whose remaining length is *n holds
// another entry, and counts it. At the end it leaves the container.
func (d *decoder) more(n *int) bool {
	if d.err != nil {
		return false
	}
	if *n < 0 {
		if d.pos >= len(d.data) {
			d.fail(errTruncated)
			return false
		}
		if d.data[d.pos] == codeBreak {
			d.pos++
			d.leave()
			return false
		}
		return true
	}
	if *n == 0 {
		d.leave()
		return false
	}
	*n--
	return true
}

// key reads a map key. It returns a definite-length text key without
// copying it, valid until the decoder's data changes.
func (d *decoder) key() []byte {
	if d.err != nil {
		return nil
	}
	if d.pos < len(d.data) {
		initial := d.data[d.pos]
		if initial>>5 == majorText && initial&0x1f < 24 {
			n := int(initial & 0x1f)
			if len(d.data)-d.pos-1 < n {
				d.fail(errTruncated)
				return nil
			}
			key := d.data[d.pos+1 : d.pos+1+n]
			d.pos += 1 + n
			return key
		}
	}
	return []byte(d.text())
}

// text reads a text string. It also reads a byte string of UTF-8, as serde
// reads a String.
func (d *decoder) text() string {
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil {
		return ""
	}
	if major != majorText && major != majorBytes {
		d.pos = start
		d.failf("expected a text string, got %s", d.describe())
		return ""
	}
	var value []byte
	if indefinite {
		value = d.chunks(major)
	} else {
		if n > uint64(len(d.data)-d.pos) {
			d.fail(errTruncated)
			return ""
		}
		value = d.data[d.pos : d.pos+int(n)]
		d.pos += int(n)
	}
	if !utf8.Valid(value) {
		d.failf("invalid UTF-8 in a text string")
		return ""
	}
	return string(value)
}

// chunks reads the definite-length chunks of a string of unknown length up
// to its break.
func (d *decoder) chunks(major byte) []byte {
	var value []byte
	for d.err == nil {
		if d.pos >= len(d.data) {
			d.fail(errTruncated)
			return nil
		}
		if d.data[d.pos] == codeBreak {
			d.pos++
			return value
		}
		chunkMajor, n, indefinite := d.head()
		if d.err != nil {
			return nil
		}
		if chunkMajor != major || indefinite {
			d.failf("invalid chunk in a string of unknown length")
			return nil
		}
		if n > uint64(len(d.data)-d.pos) {
			d.fail(errTruncated)
			return nil
		}
		value = append(value, d.data[d.pos:d.pos+int(n)]...)
		d.pos += int(n)
	}
	return nil
}

// bytes reads a payload: a byte string, a base64 text string, or an array
// of bytes, as the core reads one. A null reads as nil.
func (d *decoder) bytes() []byte {
	if d.null() {
		return nil
	}
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil {
		return nil
	}
	switch major {
	case majorBytes:
		if indefinite {
			return d.chunks(majorBytes)
		}
		if n > uint64(len(d.data)-d.pos) {
			d.fail(errTruncated)
			return nil
		}
		value := make([]byte, n)
		copy(value, d.data[d.pos:])
		d.pos += int(n)
		return value
	case majorText:
		d.pos = start
		decoded, err := base64.StdEncoding.DecodeString(d.text())
		if err != nil {
			d.failf("a payload's base64: %v", err)
		}
		return decoded
	case majorArray:
		d.pos = start
		count, _ := d.arrayHeader()
		var value []byte
		for d.more(&count) {
			b := d.uint64()
			if b > math.MaxUint8 {
				d.failf("byte %d out of range", b)
			}
			value = append(value, byte(b))
		}
		return value
	}
	d.pos = start
	d.failf("expected a byte string, got %s", d.describe())
	return nil
}

// boolean reads a boolean.
func (d *decoder) boolean() bool {
	switch d.peek() {
	case simpleTrue:
		d.pos++
		return true
	case simpleFalse:
		d.pos++
		return false
	}
	d.failf("expected a boolean, got %s", d.describe())
	return false
}

// integer reads an integer as its sign and magnitude: negative values are
// -1-magnitude.
func (d *decoder) integer() (negative bool, magnitude uint64) {
	start := d.pos
	major, n, _ := d.head()
	if d.err != nil {
		return false, 0
	}
	switch major {
	case majorUint:
		return false, n
	case majorNegint:
		return true, n
	}
	d.pos = start
	d.failf("expected an integer, got %s", d.describe())
	return false, 0
}

func (d *decoder) uint64() uint64 {
	negative, n := d.integer()
	if negative {
		d.failf("integer -%d out of range of an unsigned integer", n+1)
		return 0
	}
	return n
}

func (d *decoder) uint32() uint32 {
	n := d.uint64()
	if n > math.MaxUint32 {
		d.failf("integer %d out of range of a 32-bit integer", n)
		return 0
	}
	return uint32(n)
}

func (d *decoder) int64() int64 {
	negative, n := d.integer()
	if n > math.MaxInt64 {
		d.failf("integer out of range of a 64-bit integer")
		return 0
	}
	if negative {
		return -1 - int64(n)
	}
	return int64(n)
}

// float reads a float of any width, or an integer.
func (d *decoder) float() float64 {
	if d.err != nil {
		return 0
	}
	if d.pos >= len(d.data) {
		d.fail(errTruncated)
		return 0
	}
	switch d.data[d.pos] >> 5 {
	case majorUint:
		return float64(d.uint64())
	case majorNegint:
		return float64(d.int64())
	}
	var size int
	switch d.data[d.pos] {
	case 0xf9:
		size = 2
	case 0xfa:
		size = 4
	case 0xfb:
		size = 8
	default:
		d.failf("expected a number, got %s", d.describe())
		return 0
	}
	if len(d.data)-d.pos-1 < size {
		d.fail(errTruncated)
		return 0
	}
	var bits uint64
	for _, b := range d.data[d.pos+1 : d.pos+1+size] {
		bits = bits<<8 | uint64(b)
	}
	d.pos += 1 + size
	switch size {
	case 2:
		return halfFloat(uint16(bits))
	case 4:
		return float64(math.Float32frombits(uint32(bits)))
	}
	return math.Float64frombits(bits)
}

// millis reads a time or span in milliseconds: an integer, or a float with
// no fractional part, as the core reads one.
func (d *decoder) millis() int64 {
	if d.err != nil {
		return 0
	}
	if d.pos < len(d.data) && d.data[d.pos]>>5 <= majorNegint {
		return d.int64()
	}
	f := d.float()
	if d.err == nil && (f != math.Trunc(f) || f < math.MinInt64 || f >= math.MaxInt64) {
		d.failf("milliseconds %v are not a whole number", f)
		return 0
	}
	return int64(f)
}

// time reads a time in Unix milliseconds as the core reads one: a tag 1
// time of epoch seconds, a tag 0 RFC 3339 time, RFC 3339 text, or
// milliseconds.
func (d *decoder) time() int64 {
	if d.err != nil {
		return 0
	}
	if d.pos >= len(d.data) {
		d.fail(errTruncated)
		return 0
	}
	switch d.data[d.pos] >> 5 {
	case majorTag:
		start := d.pos
		_, tag, _ := d.head()
		switch tag {
		case 0:
			return d.rfc3339()
		case 1:
			if d.pos < len(d.data) && d.data[d.pos]>>5 <= majorNegint {
				return d.int64() * 1000
			}
			seconds := d.float()
			if d.err == nil && (math.IsNaN(seconds) || math.IsInf(seconds, 0)) {
				d.failf("time %v is not a number of seconds", seconds)
				return 0
			}
			return int64(math.Round(seconds * 1000))
		}
		d.pos = start
		d.failf("expected a time, got tag %d", tag)
		return 0
	case majorText:
		return d.rfc3339()
	}
	return d.millis()
}

// rfc3339 reads RFC 3339 text as Unix milliseconds.
func (d *decoder) rfc3339() int64 {
	text := d.text()
	if d.err != nil {
		return 0
	}
	t, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		d.failf("time %q is not RFC 3339", text)
		return 0
	}
	return t.UnixMilli()
}

// raw reads one item and returns a copy of its encoding.
func (d *decoder) raw() RawValue {
	start := d.pos
	d.skip()
	if d.err != nil {
		return nil
	}
	value := make(RawValue, d.pos-start)
	copy(value, d.data[start:d.pos])
	return value
}

// skip reads past one item.
func (d *decoder) skip() {
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil {
		return
	}
	switch major {
	case majorUint, majorNegint:
	case majorBytes, majorText:
		if indefinite {
			d.chunks(major)
			return
		}
		if n > uint64(len(d.data)-d.pos) {
			d.fail(errTruncated)
			return
		}
		d.pos += int(n)
	case majorArray, majorMap:
		if !d.enter() {
			return
		}
		count := -1
		if !indefinite {
			if n > uint64(len(d.data)-d.pos) {
				d.fail(errTruncated)
				return
			}
			count = int(n)
		}
		for d.more(&count) {
			d.skip()
			if major == majorMap {
				d.skip()
			}
		}
	case majorTag:
		if !d.enter() {
			return
		}
		d.skip()
		d.leave()
	case majorSimple:
		initial := d.data[start]
		switch {
		case initial&0x1f < 24:
		case initial == 0xf8 || initial == 0xf9 || initial == 0xfa || initial == 0xfb:
			// head read the value's bytes as its argument.
		default:
			d.pos = start
			d.failf("invalid CBOR initial byte 0x%02x", initial)
		}
	}
}

// any reads a value of unknown shape: maps as map[string]any, arrays as
// []any, text as string, byte strings as []byte, unsigned integers as
// uint64, negative ones as int64, floats as float64, booleans, and null as
// nil. A time reads as a Timestamp, and another tag as its content.
func (d *decoder) any() any {
	if d.err != nil {
		return nil
	}
	if d.pos >= len(d.data) {
		d.fail(errTruncated)
		return nil
	}
	initial := d.data[d.pos]
	switch initial >> 5 {
	case majorUint:
		return d.uint64()
	case majorNegint:
		return d.int64()
	case majorBytes:
		return d.bytes()
	case majorText:
		return d.text()
	case majorArray:
		n, _ := d.arrayHeader()
		capacity := max(n, 0)
		list := make([]any, 0, min(capacity, 1024))
		for d.more(&n) {
			list = append(list, d.any())
		}
		return list
	case majorMap:
		n, _ := d.mapHeader()
		m := make(map[string]any, min(max(n, 0), 1024))
		for d.more(&n) {
			key := d.text()
			m[key] = d.any()
		}
		return m
	case majorTag:
		start := d.pos
		if _, tag, _ := d.head(); tag == 0 || tag == 1 {
			d.pos = start
			return Timestamp(d.time())
		}
		if !d.enter() {
			return nil
		}
		value := d.any()
		d.leave()
		return value
	}
	switch initial {
	case simpleFalse, simpleTrue:
		return d.boolean()
	case simpleNull, simpleUndefined:
		d.pos++
		return nil
	case 0xf9, 0xfa, 0xfb:
		return d.float()
	}
	d.failf("unsupported CBOR initial byte 0x%02x", initial)
	return nil
}

// stringMap reads a map of strings; null reads as nil.
func (d *decoder) stringMap() map[string]string {
	n, ok := d.mapHeader()
	if !ok {
		return nil
	}
	m := make(map[string]string, min(max(n, 0), 1024))
	for d.more(&n) {
		key := d.text()
		m[key] = d.text()
	}
	return m
}

// anyMap reads a map of values; null reads as nil.
func (d *decoder) anyMap() map[string]any {
	n, ok := d.mapHeader()
	if !ok {
		return nil
	}
	m := make(map[string]any, min(max(n, 0), 1024))
	for d.more(&n) {
		key := d.text()
		m[key] = d.any()
	}
	return m
}

// tag reads the text value of a union's tag field without moving past the
// map: the tag is usually the map's first entry.
func (d *decoder) tag(field string) string {
	if d.err != nil {
		return ""
	}
	start, depth := d.pos, d.depth
	defer func() { d.pos, d.depth = start, depth }()
	n, ok := d.mapHeader()
	if !ok {
		d.failf("expected a map with a %q, got null", field)
		return ""
	}
	for d.more(&n) {
		if string(d.key()) == field {
			value := d.text()
			if d.err != nil {
				return ""
			}
			return value
		}
		d.skip()
	}
	if d.err == nil {
		d.failf("a union without its %q", field)
	}
	return ""
}

// describe names the next item's type for an error.
func (d *decoder) describe() string {
	if d.pos >= len(d.data) {
		return "the end of the data"
	}
	initial := d.data[d.pos]
	switch initial >> 5 {
	case majorUint, majorNegint:
		return "an integer"
	case majorBytes:
		return "a byte string"
	case majorText:
		return "a text string"
	case majorArray:
		return "an array"
	case majorMap:
		return "a map"
	case majorTag:
		return "a tag"
	}
	switch initial {
	case simpleFalse, simpleTrue:
		return "a boolean"
	case simpleNull:
		return "null"
	case simpleUndefined:
		return "undefined"
	case 0xf9, 0xfa, 0xfb:
		return "a float"
	}
	return "the simple value 0x" + strconv.FormatUint(uint64(initial), 16)
}

// fieldError wraps the decoder's error with the type and field it failed
// in, once.
func (d *decoder) fieldError(typ string, key []byte) error {
	var located *DecodeError
	if errors.As(d.err, &located) {
		return d.err
	}
	return &DecodeError{Type: typ, Field: string(key), Offset: d.pos, Err: d.err}
}

// DecodeError is CBOR that does not decode to a protocol type: the type and
// field it failed in, and why.
type DecodeError struct {
	// Type is the protocol type being decoded.
	Type string
	// Field is the key of the field that failed.
	Field string
	// Offset is how far into the data it failed.
	Offset int
	// Err is why.
	Err error
}

// Error describes the failure.
func (e *DecodeError) Error() string {
	return fmt.Sprintf("protocol: %s.%s: %v", e.Type, e.Field, e.Err)
}

// Unwrap returns why it failed.
func (e *DecodeError) Unwrap() error { return e.Err }

// halfFloat returns an IEEE 754 half-precision float's value.
func halfFloat(bits uint16) float64 {
	sign := 1.0
	if bits&0x8000 != 0 {
		sign = -1
	}
	exponent, fraction := int(bits>>10&0x1f), float64(bits&0x3ff)
	switch exponent {
	case 0:
		return sign * math.Ldexp(fraction, -24)
	case 0x1f:
		if fraction == 0 {
			return math.Inf(int(sign))
		}
		return math.NaN()
	}
	return sign * math.Ldexp(fraction+1024, exponent-25)
}
