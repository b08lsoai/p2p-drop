package rudp

import (
	"crypto/sha256"
	"encoding/binary"
)

// START carries the 8-byte file size followed by its SHA-256 digest.
const startBodySize = 8 + sha256.Size

type receiver struct {
	active     bool
	transferID [16]byte
	fileSize   uint64
	fileHash   [sha256.Size]byte
	next       uint32 // First missing chunk.
	file       *os.File
}

// The return flag tells the caller whether to send READY.
func (r *receiver) handleStart(p packet) (packet, bool) {
	if p.kind != start || p.seq != 0 || len(p.body) != startBodySize {
		return packet{}, false
	}

	fileSize := binary.BigEndian.Uint64(p.body[:8])
	// The final ACK must still fit the total chunk count in its uint32 seq.
	if fileSize > math.MaxUint32*chunkSize {
		return packet{}, false
	}
	var fileHash [sha256.Size]byte
	copy(fileHash[:], p.body[8:])

	if r.active {
		// If READY was lost, answer the matching retry and keep our progress.
		if p.transferID != r.transferID || fileSize != r.fileSize || fileHash != r.fileHash {
			return packet{}, false
		}
	} else {
		r.active = true
		r.transferID = p.transferID
		r.fileSize = fileSize
		r.fileHash = fileHash
		r.next = 0
	}

	return packet{kind: ready, id: r.id}, true
}
