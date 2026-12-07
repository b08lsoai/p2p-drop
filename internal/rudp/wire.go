package rudp

const (
	datagramSize = 1200
	headerSize   = 25
	chunkSize    = datagramSize - headerSize
	sackBits     = 128
	bitmapSize   = sackBits / 8
)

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

// One packet per UDP datagram. Multibyte integers are big-endian.
// Bytes 21–24 carry the IEEE CRC32 of bytes 0–20 and the body.
//
// ACK confirms chunks below seq. Bitmap bit i confirms seq+i (LSB first).
// Bit 0 stays clear.
type packet struct {
	kind kind     // Byte 0.
	id   [16]byte // Bytes 1–16. Random ID shared by all packets in a transfer.
	seq  uint32   // Bytes 17–20. DATA index, ACK first missing index, zero otherwise.
	body []byte   // Byte 25 onward.
}
