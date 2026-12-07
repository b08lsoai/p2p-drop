package rudp

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

const (
	sendAttempts       = 5
	replyTimeout       = 300 * time.Millisecond
	finishAttempts     = 30
	finishReplyTimeout = time.Second
	sendWindowSize     = 64
)

type sender struct {
	conn       net.PacketConn
	peer       net.Addr
	file       *os.File
	transferID [16]byte
	fileSize   uint64
}

// pendingChunk tracks a DATA packet until an ACK confirms it.
type pendingChunk struct {
	seq      uint32    // Chunk index in the file.
	wire     []byte    // Encoded packet reused for every retry.
	attempts int       // Sends so far, including the first one.
	deadline time.Time // ACK deadline for the most recent send.
}

// Send transfers one file and waits for DONE. The caller owns the socket and file.
func Send(conn net.PacketConn, peer net.Addr, file *os.File) error {
	s := sender{conn: conn, peer: peer, file: file}
	if err := s.startTransfer(); err != nil {
		return err
	}
	if err := s.sendChunks(); err != nil {
		return err
	}
	return s.finishTransfer()
}

// startTransfer sends START up to five times, waiting up to 300 ms for READY each time.
func (s *sender) startTransfer() error {
	p, err := s.prepareStart()
	if err != nil {
		return err
	}
	_, err = s.sendAndWait(p, sendAttempts, replyTimeout, func(reply packet) bool {
		return reply.kind == ready && reply.seq == 0 && len(reply.body) == 0
	})
	if err != nil {
		return fmt.Errorf("START handshake: %w", err)
	}
	return nil
}

// sendChunks sends file data and returns once all chunks are acknowledged.
// The window spans sendWindowSize indexes from the first unacknowledged
// chunk. ACK and SACK remove confirmed entries from pending, and the window
// slides past contiguous confirmed chunks.
//
// The earliest pending deadline determines which chunk to resend. The
// transfer fails if that chunk runs out of attempts.
func (s *sender) sendChunks() error {
	if s.file == nil {
		return errors.New("send DATA: input file is not open")
	}

	totalChunks := chunkCount(s.fileSize)
	if totalChunks == 0 {
		return nil
	}

	fileBuf := make([]byte, chunkSize)
	replyBuf := make([]byte, datagramSize+1)
	pending := make(map[uint32]*pendingChunk, sendWindowSize)
	var base, next uint32 // Oldest unacknowledged chunk and next unsent chunk.
	defer s.conn.SetReadDeadline(time.Time{})

	for base < totalChunks {
		// Fill the open slots before waiting for another ACK.
		for next < totalChunks && next-base < sendWindowSize {
			offset := uint64(next) * chunkSize
			body := fileBuf[:min(chunkSize, s.fileSize-offset)]
			if _, err := s.file.ReadAt(body, int64(offset)); err != nil {
				return fmt.Errorf("read chunk %d: %w", next, err)
			}
			wire, err := marshalPacket(packet{kind: data, transferID: s.transferID, seq: next, body: body})
			if err != nil {
				return err
			}
			chunk := &pendingChunk{seq: next, wire: wire}
			if err := s.sendData(chunk); err != nil {
				return err
			}
			pending[next] = chunk
			next++
		}

		// Use a single socket deadline for the next chunk due for a retry.
		earliest := pending[base]
		for _, chunk := range pending {
			if chunk.deadline.Before(earliest.deadline) {
				earliest = chunk
			}
		}
		if err := s.conn.SetReadDeadline(earliest.deadline); err != nil {
			return fmt.Errorf("set ACK deadline: %w", err)
		}
		reply, err := s.readReply(replyBuf)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			if err := s.sendData(earliest); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		// Bit 0 must be clear because reply.seq is the first missing chunk.
		if reply.kind != ack || reply.seq < base || reply.seq > next ||
			len(reply.body) != bitmapSize || reply.body[0]&1 != 0 {
			continue
		}
		for seq := range pending {
			if ackConfirms(reply, seq) {
				delete(pending, seq)
			}
		}
		for base < next && pending[base] == nil {
			base++
		}
	}
	return nil
}

func (s *sender) sendData(chunk *pendingChunk) error {
	if chunk.attempts >= sendAttempts {
		return fmt.Errorf("send chunk %d: no ACK after %d attempts: %w", chunk.seq, chunk.attempts, os.ErrDeadlineExceeded)
	}
	if _, err := s.conn.WriteTo(chunk.wire, s.peer); err != nil {
		return fmt.Errorf("send chunk %d: %w", chunk.seq, err)
	}
	chunk.attempts++
	chunk.deadline = time.Now().Add(replyTimeout)
	return nil
}

func ackConfirms(reply packet, seq uint32) bool {
	if seq < reply.seq {
		return true
	}
	bit := seq - reply.seq
	return bit < sackBits && reply.body[bit/8]&(1<<(bit%8)) != 0
}

func (s *sender) finishTransfer() error {
	p := packet{kind: finish, transferID: s.transferID}
	// File verification takes longer than acknowledging a chunk.
	reply, err := s.sendAndWait(p, finishAttempts, finishReplyTimeout, func(reply packet) bool {
		return reply.seq == 0 && ((reply.kind == done && len(reply.body) == 0) ||
			(reply.kind == rejected && len(reply.body) == 1))
	})
	if err != nil {
		return fmt.Errorf("FINISH handshake: %w", err)
	}
	if reply.kind == rejected {
		if reply.body[0] == hashMismatchReason {
			return errors.New("receiver rejected file: SHA-256 mismatch")
		}
		return fmt.Errorf("receiver rejected file with reason 0x%02x", reply.body[0])
	}
	return nil
}

func (s *sender) sendAndWait(p packet, attempts int, timeout time.Duration, acceptReply func(packet) bool) (packet, error) {
	if s.peer == nil {
		return packet{}, errors.New("peer address is missing")
	}
	// Encode once so every retry sends the same bytes.
	wire, err := marshalPacket(p)
	if err != nil {
		return packet{}, err
	}

	buf := make([]byte, datagramSize+1)
	// Clear the read deadline before the next exchange.
	defer s.conn.SetReadDeadline(time.Time{})
	for attempt := 0; attempt < attempts; attempt++ {
		if _, err := s.conn.WriteTo(wire, s.peer); err != nil {
			return packet{}, fmt.Errorf("write datagram: %w", err)
		}
		// Unrelated packets do not extend the wait for a reply.
		if err := s.conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			return packet{}, fmt.Errorf("set reply deadline: %w", err)
		}

		for {
			reply, err := s.readReply(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break // Retry the same packet.
			}
			if err != nil {
				return packet{}, err
			}
			if acceptReply(reply) {
				return reply, nil
			}
		}
	}
	return packet{}, fmt.Errorf("no matching reply after %d attempts: %w", attempts, os.ErrDeadlineExceeded)
}

func (s *sender) readReply(buf []byte) (packet, error) {
	for {
		n, from, err := s.conn.ReadFrom(buf)
		if err != nil {
			return packet{}, fmt.Errorf("read reply: %w", err)
		}
		if from.String() != s.peer.String() {
			continue
		}
		reply, err := unmarshalPacket(buf[:n])
		if err == nil && reply.transferID == s.transferID {
			return reply, nil
		}
	}
}

func (s *sender) prepareStart() (packet, error) {
	if s.file == nil {
		return packet{}, errors.New("send START: input file is not open")
	}
	info, err := s.file.Stat()
	if err != nil {
		return packet{}, fmt.Errorf("read input file metadata: %w", err)
	}
	if !info.Mode().IsRegular() {
		return packet{}, errors.New("send START: input must be a regular file")
	}
	size := info.Size()
	if size < 0 || size > maxFileSize {
		return packet{}, fmt.Errorf("input size %d bytes is outside the range 0–%d", size, int64(maxFileSize))
	}

	hash := sha256.New()
	// Hash from the beginning without moving the file cursor.
	// Read one extra byte to detect growth since Stat.
	n, err := io.Copy(hash, io.NewSectionReader(s.file, 0, size+1))
	if err != nil {
		return packet{}, fmt.Errorf("hash input file: %w", err)
	}
	if n != size {
		return packet{}, errors.New("input file size changed while hashing")
	}

	if _, err := rand.Read(s.transferID[:]); err != nil {
		return packet{}, fmt.Errorf("generate transfer ID: %w", err)
	}
	s.fileSize = uint64(size)
	body := make([]byte, startBodySize)
	binary.BigEndian.PutUint64(body[:8], s.fileSize)
	copy(body[8:], hash.Sum(nil))
	return packet{kind: start, transferID: s.transferID, body: body}, nil
}
