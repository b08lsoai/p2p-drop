package rudp

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

const finishLinger = 2 * time.Second

type receiver struct {
	active      bool
	transferID  [16]byte
	fileSize    uint64
	written     uint64 // Includes chunks written ahead of a gap.
	fileHash    [sha256.Size]byte
	next        uint32              // First missing chunk.
	savedAhead  map[uint32]struct{} // Indexes already written beyond next.
	file        *os.File
	finishReply packet // Cached DONE or REJECTED for retries.
}

// Receive handles one transfer on a listening UDP socket. The caller owns
// the socket and the empty file, which must be open for reading and writing.
// It waits for START until the read deadline set by the caller, if any, then fails if the sender goes silent for
// IdleTimeout before the final check.
func Receive(conn net.PacketConn, file *os.File) error {
	return ReceiveWithProgress(conn, file, nil)
}

// ReceiveWithProgress reports the file size and each new write after replying to the sender.
func ReceiveWithProgress(conn net.PacketConn, file *os.File, report func(Progress)) error {
	if file == nil {
		return errors.New("receive file: output file is not open")
	}

	r := receiver{file: file}
	var peer net.Addr
	finished := false
	// The extra byte lets us detect an oversized datagram even if it is truncated.
	buf := make([]byte, datagramSize+1)
	for {
		n, from, err := conn.ReadFrom(buf)
		if err != nil {
			if finished && errors.Is(err, os.ErrDeadlineExceeded) {
				if r.finishReply.kind == rejected {
					return errors.New("received file SHA-256 mismatch")
				}
				return nil
			}
			if errors.Is(err, os.ErrDeadlineExceeded) {
				return fmt.Errorf("receive file: no data from sender for %v: %w", IdleTimeout, err)
			}
			return fmt.Errorf("read UDP datagram: %w", err)
		}
		if peer != nil && from.String() != peer.String() {
			continue
		}

		p, err := unmarshalPacket(buf[:n])
		if err != nil {
			continue
		}
		wasActive, previousBytes := r.active, r.written
		reply, shouldReply, err := r.handlePacket(p)
		if err != nil {
			return err
		}
		if !shouldReply {
			continue
		}
		if peer == nil {
			peer = from
			defer conn.SetReadDeadline(time.Time{})
		}

		wire, err := marshalPacket(reply)
		if err != nil {
			return err
		}
		if _, err := conn.WriteTo(wire, peer); err != nil {
			return fmt.Errorf("send UDP reply: %w", err)
		}
		if report != nil && (!wasActive || r.written != previousBytes) {
			report(Progress{Bytes: r.written, Total: r.fileSize})
		}
		if finished {
			continue
		}
		if reply.kind == done || reply.kind == rejected {
			// Keep answering FINISH briefly in case the final reply was lost.
			if err := conn.SetReadDeadline(time.Now().Add(finishLinger)); err != nil {
				return fmt.Errorf("set final reply deadline: %w", err)
			}
			finished = true
			continue
		}
		if err := conn.SetReadDeadline(time.Now().Add(IdleTimeout)); err != nil {
			return fmt.Errorf("set idle deadline: %w", err)
		}
	}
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
	if fileSize > maxFileSize {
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

	_, alreadySaved := r.savedAhead[p.seq]
	if p.seq < r.next || p.seq-r.next >= sackBits || alreadySaved {
		return r.ackPacket(), true, nil
	}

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
	r.written += uint64(len(p.body))

	if p.seq == r.next {
		r.next++
		// Once the gap is filled, advance past chunks we already saved.
		for {
			if _, saved := r.savedAhead[r.next]; !saved {
				break
			}
			delete(r.savedAhead, r.next)
			r.next++
		}
	} else {
		if r.savedAhead == nil {
			r.savedAhead = make(map[uint32]struct{})
		}
		r.savedAhead[p.seq] = struct{}{}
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

	if r.next != chunkCount(r.fileSize) {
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
		r.finishReply = packet{kind: rejected, transferID: r.transferID, body: []byte{hashMismatchReason}}
		return r.finishReply, true, nil
	}
	if err := r.file.Sync(); err != nil {
		return packet{}, false, fmt.Errorf("save received file: %w", err)
	}

	r.finishReply = packet{kind: done, transferID: r.transferID}
	return r.finishReply, true, nil
}

func (r *receiver) ackPacket() packet {
	bitmap := make([]byte, bitmapSize)
	for seq := range r.savedAhead {
		bit := seq - r.next
		bitmap[bit/8] |= 1 << (bit % 8)
	}
	return packet{
		kind:       ack,
		transferID: r.transferID,
		seq:        r.next,
		body:       bitmap,
	}
}
