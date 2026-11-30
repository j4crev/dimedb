package dimedb

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"time"
)

// UUIDv7 generates an RFC 9562 UUIDv7 string (48-bit Unix millisecond timestamp
// in the top bits), compatible with dimeDB's RetryWindowMs / LookupWindowMs.
func UUIDv7() string {
	return UUIDv7At(time.Now().UnixMilli())
}

// UUIDv7At generates a UUIDv7 string using the supplied Unix millisecond timestamp.
func UUIDv7At(nowMs int64) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	ts := uint64(nowMs)
	b[0] = byte(ts >> 40)
	b[1] = byte(ts >> 32)
	b[2] = byte(ts >> 24)
	b[3] = byte(ts >> 16)
	b[4] = byte(ts >> 8)
	b[5] = byte(ts)
	b[6] = (b[6] & 0x0f) | 0x70 // version 7
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		binary.BigEndian.Uint32(b[0:4]),
		binary.BigEndian.Uint16(b[4:6]),
		binary.BigEndian.Uint16(b[6:8]),
		binary.BigEndian.Uint16(b[8:10]),
		b[10:16],
	)
}
