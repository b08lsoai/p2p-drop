package rudp

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

// START carries the 8-byte file size followed by its SHA-256 digest.
const startBodySize = 8 + sha256.Size

type receiver struct {
	active      bool
	transferID  [16]byte
	fileSize    uint64
	fileHash    [sha256.Size]byte
	next        uint32 // First missing chunk.
	file        *os.File
	finishReply packet // Cached DONE or REJECTED for retries.
}

func (r *receiver) handlePacket(p packet) (packet, bool, error) {
	switch p.kind {
	case start:
		reply, shouldReply := r.handleStart(p)
		return reply, shouldReply, nil
	case data:
		return r.handleData(p)
	case finish:
		return r.handleFinish(p)
	default:
		return packet{}, false, nil
	}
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

	return packet{kind: ready, transferID: r.transferID}, true
}

// The return flag tells the caller whether to send ACK.
func (r *receiver) handleData(p packet) (packet, bool, error) {
	if p.kind != data || !r.active || p.transferID != r.transferID {
		return packet{}, false, nil
	}

	if p.seq == r.next {
		offset := uint64(p.seq) * chunkSize
		if offset >= r.fileSize || uint64(len(p.body)) != min(chunkSize, r.fileSize-offset) {
			return packet{}, false, nil
		}
		if r.file == nil {
			return packet{}, false, fmt.Errorf("write chunk %d: receiver file is not open", p.seq)
		}
		if _, err := r.file.WriteAt(p.body, int64(offset)); err != nil {
			return packet{}, false, fmt.Errorf("write chunk %d: %w", p.seq, err)
		}
		r.next++
	}

	return r.ackPacket(), true, nil
}

// The return flag tells the caller whether to send a reply.
func (r *receiver) handleFinish(p packet) (packet, bool, error) {
	if p.kind != finish || !r.active || p.transferID != r.transferID || p.seq != 0 || len(p.body) != 0 {
		return packet{}, false, nil
	}
	if r.finishReply.kind != 0 {
		return r.finishReply, true, nil
	}

	totalChunks := (r.fileSize + chunkSize - 1) / chunkSize
	if uint64(r.next) != totalChunks {
		return r.ackPacket(), true, nil
	}
	if r.file == nil {
		return packet{}, false, errors.New("verify file: receiver file is not open")
	}

	hash := sha256.New()
	expectedSize := int64(r.fileSize)
	// Read one extra byte to detect a file longer than START advertised.
	n, err := io.Copy(hash, io.NewSectionReader(r.file, 0, expectedSize+1))
	if err != nil {
		return packet{}, false, fmt.Errorf("hash received file: %w", err)
	}
	if n != expectedSize {
		return packet{}, false, fmt.Errorf("read %d bytes from received file, want %d", n, expectedSize)
	}
	if !bytes.Equal(hash.Sum(nil), r.fileHash[:]) {
		r.finishReply = packet{kind: rejected, transferID: r.transferID, body: []byte{0x01}}
		return r.finishReply, true, nil
	}
	if err := r.file.Sync(); err != nil {
		return packet{}, false, fmt.Errorf("save received file: %w", err)
	}

	r.finishReply = packet{kind: done, transferID: r.transferID}
	return r.finishReply, true, nil
}

func (r *receiver) ackPacket() packet {
	return packet{
		kind:       ack,
		transferID: r.transferID,
		seq:        r.next,
		body:       make([]byte, bitmapSize),
	}
}
