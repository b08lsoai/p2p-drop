package rudp

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	datagramSize = 1200
	headerSize   = 25
	chunkSize    = datagramSize - headerSize
	sackBits     = 128
	bitmapSize   = sackBits / 8
)

// START carries the 8-byte file size followed by its SHA-256 digest.
const startBodySize = 8 + sha256.Size

// The final ACK carries the total chunk count in a uint32.
const maxFileSize = math.MaxUint32 * chunkSize

func chunkCount(fileSize uint64) uint32 {
	return uint32((fileSize + chunkSize - 1) / chunkSize)
}

type kind byte

// Transfer flow: START/READY, DATA/ACK, FINISH/DONE.
const (
	start    kind = 0x01 // File size (8 bytes), then SHA-256 (32 bytes).
	ready    kind = 0x02 // Empty body.
	data     kind = 0x03 // Chunk contents, up to chunkSize bytes.
	ack      kind = 0x04 // SACK bitmap of bitmapSize bytes.
	finish   kind = 0x05 // Empty body.
	done     kind = 0x06 // File verified and saved. Empty body.
	rejected kind = 0x07 // One reason byte. 0x01 means SHA-256 mismatch.
)

const hashMismatchReason byte = 0x01

// One packet per UDP datagram. Multibyte integers are big-endian.
// Bytes 21–24 carry the IEEE CRC32 of bytes 0–20 and the body.
//
// ACK confirms chunks below seq. Bitmap bit i confirms seq+i (LSB first).
// Bit 0 stays clear.
type packet struct {
	kind       kind     // Byte 0.
	transferID [16]byte // Bytes 1–16. Random ID shared by all packets in a transfer.
	seq        uint32   // Bytes 17–20. DATA index, ACK first missing index, zero otherwise.
	body       []byte   // Byte 25 onward.
}

func marshalPacket(p packet) ([]byte, error) {
	if len(p.body) > chunkSize {
		return nil, fmt.Errorf("packet body is %d bytes, maximum is %d", len(p.body), chunkSize)
	}

	buf := make([]byte, headerSize+len(p.body))
	buf[0] = byte(p.kind)
	copy(buf[1:17], p.transferID[:])
	binary.BigEndian.PutUint32(buf[17:21], p.seq)
	copy(buf[headerSize:], p.body)

	binary.BigEndian.PutUint32(buf[21:25], packetChecksum(buf))
	return buf, nil
}

func unmarshalPacket(buf []byte) (packet, error) {
	if len(buf) < headerSize || len(buf) > datagramSize {
		return packet{}, fmt.Errorf("packet length is %d bytes, want %d–%d", len(buf), headerSize, datagramSize)
	}

	expected := binary.BigEndian.Uint32(buf[21:25])
	actual := packetChecksum(buf)
	if actual != expected {
		return packet{}, fmt.Errorf("packet CRC32 mismatch: header has %08x, calculated %08x", expected, actual)
	}

	p := packet{
		kind: kind(buf[0]),
		seq:  binary.BigEndian.Uint32(buf[17:21]),
		body: bytes.Clone(buf[headerSize:]),
	}
	copy(p.transferID[:], buf[1:17])
	return p, nil
}

func packetChecksum(buf []byte) uint32 {
	checksum := crc32.ChecksumIEEE(buf[:21])
	return crc32.Update(checksum, crc32.IEEETable, buf[headerSize:])
}
