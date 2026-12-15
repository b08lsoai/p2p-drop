package rudp

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

const (
	datagramSize = 1200
	headerSize   = 28
	chunkSize    = datagramSize - headerSize
	sackBits     = 128
	bitmapSize   = sackBits / 8
)

// Every packet starts with the magic bytes and the format version. They tell
// RUDP apart from JSON signaling on the same socket and reject other versions.
const (
	magic0  = 'P'
	magic1  = 'D'
	version = 1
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
// Bytes 0–1 are the magic "PD" and byte 2 is the version.
// Bytes 24–27 carry the IEEE CRC32 of bytes 0–23 and the body.
//
// ACK confirms chunks below seq. Bitmap bit i confirms seq+i (LSB first).
// Bit 0 stays clear.
type packet struct {
	kind       kind     // Byte 3.
	transferID [16]byte // Bytes 4–19. Random ID shared by all packets in a transfer.
	seq        uint32   // Bytes 20–23. DATA index, ACK first missing index, zero otherwise.
	body       []byte   // Byte 28 onward.
}

func marshalPacket(p packet) ([]byte, error) {
	if len(p.body) > chunkSize {
		return nil, fmt.Errorf("packet body is %d bytes, maximum is %d", len(p.body), chunkSize)
	}

	buf := make([]byte, headerSize+len(p.body))
	buf[0], buf[1], buf[2] = magic0, magic1, version
	buf[3] = byte(p.kind)
	copy(buf[4:20], p.transferID[:])
	binary.BigEndian.PutUint32(buf[20:24], p.seq)
	copy(buf[headerSize:], p.body)

	binary.BigEndian.PutUint32(buf[24:28], packetChecksum(buf))
	return buf, nil
}

// IsPacket reports whether a datagram looks like RUDP of any version. It lets
// other protocols share the socket and does not validate the packet.
func IsPacket(buf []byte) bool {
	return len(buf) >= 2 && buf[0] == magic0 && buf[1] == magic1
}

func unmarshalPacket(buf []byte) (packet, error) {
	if len(buf) < headerSize || len(buf) > datagramSize {
		return packet{}, fmt.Errorf("packet length is %d bytes, want %d–%d", len(buf), headerSize, datagramSize)
	}

	if !IsPacket(buf) {
		return packet{}, errors.New("datagram is not an RUDP packet")
	}
	if buf[2] != version {
		return packet{}, fmt.Errorf("RUDP version is %d, want %d", buf[2], version)
	}

	expected := binary.BigEndian.Uint32(buf[24:28])
	actual := packetChecksum(buf)
	if actual != expected {
		return packet{}, fmt.Errorf("packet CRC32 mismatch: header has %08x, calculated %08x", expected, actual)
	}

	p := packet{
		kind: kind(buf[3]),
		seq:  binary.BigEndian.Uint32(buf[20:24]),
		body: bytes.Clone(buf[headerSize:]),
	}
	copy(p.transferID[:], buf[4:20])
	return p, nil
}

func packetChecksum(buf []byte) uint32 {
	checksum := crc32.ChecksumIEEE(buf[:24])
	return crc32.Update(checksum, crc32.IEEETable, buf[headerSize:])
}
