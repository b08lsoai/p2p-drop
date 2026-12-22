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
	replyTimeout      = 300 * time.Millisecond
	startAttempts     = 10
	finishAttempts    = 100 // Allows 30 seconds for file verification.
	initialWindowSize = 4
	minWindowSize     = 2
	maxWindowSize     = sackBits

	// reorderThreshold is how many later packets must be confirmed before
	// an unconfirmed one is considered lost rather than reordered.
	reorderThreshold = 3

	// IdleTimeout ends a transfer when the peer stays silent this long.
	IdleTimeout = 15 * time.Second
)

type sender struct {
	conn       net.PacketConn
	peer       net.Addr
	file       *os.File
	transferID [16]byte
	fileSize   uint64
	rtt        rttEstimator
	sendCount  uint64 // DATA packets sent so far, including retries.
	ackedBytes uint64 // Unique file bytes confirmed by ACK or SACK.
	start      packet // Prepared START.
}

// Progress counts unique file bytes acknowledged by the sender's peer or
// written by the receiver. Only the sender knows RTT, Window and Retransmits.
type Progress struct {
	Bytes, Total uint64
	RTT          time.Duration
	Window       uint32
	Retransmits  uint64
}

// Upload is a hashed file that is ready to be sent once.
type Upload struct {
	s sender
}

// Prepare hashes the file. Hashing a large file takes long enough for a NAT to
// forget an idle path, so do it before connecting to the peer.
func Prepare(file *os.File) (*Upload, error) {
	u := &Upload{s: sender{file: file, rtt: newRTTEstimator()}}
	var err error
	u.s.start, err = u.s.prepareStart()
	if err != nil {
		return nil, err
	}
	return u, nil
}

// Send transfers the file and waits for DONE. The caller owns the socket and file.
func (u *Upload) Send(conn net.PacketConn, peer net.Addr) error {
	return u.SendWithProgress(conn, peer, nil)
}

// SendWithProgress reports DATA progress synchronously. Success still requires DONE.
func (u *Upload) SendWithProgress(conn net.PacketConn, peer net.Addr, report func(Progress)) error {
	s := &u.s
	s.conn, s.peer = conn, peer
	if err := s.startTransfer(); err != nil {
		return err
	}
	if err := s.sendChunks(report); err != nil {
		return err
	}
	return s.finishTransfer()
}

// pendingChunk tracks a DATA packet until an ACK confirms it.
type pendingChunk struct {
	seq      uint32    // Chunk index in the file.
	wire     []byte    // Encoded packet reused for every retry.
	order    uint64    // Position of the most recent send among all DATA sends.
	sentAt   time.Time // Time of the most recent send.
	deadline time.Time // ACK deadline for the most recent send.
	resent   bool      // Sent more than once, so its RTT is ambiguous.
	skipped  int       // Packets sent later but already confirmed.
	lost     bool      // Waiting to be sent again; not in flight.
}

type congestionWindow struct {
	size        uint32
	confirmed   uint32 // New confirmations counted toward the next increase.
	recoveryEnd uint32 // First unsent index when the most recent loss was detected.
}

func (w *congestionWindow) onAck(base, newlyConfirmed uint32) {
	if base < w.recoveryEnd || w.size == maxWindowSize {
		return
	}
	w.confirmed += newlyConfirmed
	// Grow by one after confirming a window's worth of new data.
	for w.confirmed >= w.size && w.size < maxWindowSize {
		w.confirmed -= w.size
		w.size++
	}
}

func (w *congestionWindow) onLoss(base, next uint32) {
	// Treat losses among the same outstanding chunks as one episode.
	if base < w.recoveryEnd {
		return
	}
	w.size = max(minWindowSize, w.size/2)
	w.confirmed = 0
	w.recoveryEnd = next
}

// Send prepares and transfers one file.
func Send(conn net.PacketConn, peer net.Addr, file *os.File) error {
	u, err := Prepare(file)
	if err != nil {
		return err
	}
	return u.Send(conn, peer)
}

// startTransfer sends START up to ten times, waiting up to 300 ms for READY each time.
func (s *sender) startTransfer() error {
	began := time.Now()
	_, err := s.sendAndWait(s.start, startAttempts, replyTimeout, func(reply packet) bool {
		return reply.kind == ready && reply.seq == 0 && len(reply.body) == 0
	})
	if err != nil {
		return fmt.Errorf("START handshake: %w", err)
	}
	// A reply before the first retry gives an unambiguous RTT sample.
	if elapsed := time.Since(began); elapsed < replyTimeout {
		s.rtt.observe(elapsed)
	}
	return nil
}

// sendChunks sends file data and returns once all chunks are acknowledged.
//
// The congestion window limits packets in flight: sent, not confirmed, and not
// considered lost. A chunk is lost when its retransmission timeout expires or
// when reorderThreshold packets sent after it are confirmed (fast retransmit).
// Lost chunks are sent again before new ones. New chunks stay within sackBits
// of the first unacknowledged one, because SACK cannot describe more.
//
// Retries have no per-chunk limit: the transfer fails only after IdleTimeout
// without an ACK.
func (s *sender) sendChunks(report func(Progress)) error {
	if s.file == nil {
		return errors.New("send DATA: input file is not open")
	}

	totalChunks := chunkCount(s.fileSize)
	if report != nil {
		report(Progress{Total: s.fileSize, Window: initialWindowSize, RTT: s.rtt.srtt})
	}
	if totalChunks == 0 {
		return nil
	}

	replyBuf := make([]byte, datagramSize+1)
	pending := make(map[uint32]*pendingChunk, initialWindowSize)
	window := congestionWindow{size: initialWindowSize}
	var base, next uint32 // Oldest unacknowledged chunk and next unsent chunk.
	var lastBackoff time.Time
	lastAck := time.Now()
	defer s.conn.SetReadDeadline(time.Time{})

	for base < totalChunks {
		// Fill the open slots before waiting for another ACK.
		for flying := inFlight(pending); flying < window.size; flying++ {
			var chunk *pendingChunk
			if int(flying) < len(pending) {
				chunk = firstLost(pending)
			} else {
				if next == totalChunks || next-base >= sackBits {
					break
				}
				var err error
				if chunk, err = s.readChunk(next); err != nil {
					return err
				}
				pending[next] = chunk
				next++
			}
			if err := s.sendData(chunk); err != nil {
				return err
			}
		}

		deadline := lastAck.Add(IdleTimeout)
		for _, chunk := range pending {
			if !chunk.lost && chunk.deadline.Before(deadline) {
				deadline = chunk.deadline
			}
		}
		if err := s.conn.SetReadDeadline(deadline); err != nil {
			return fmt.Errorf("set ACK deadline: %w", err)
		}
		reply, err := s.readReply(replyBuf)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			now := time.Now()
			if now.Sub(lastAck) >= IdleTimeout {
				return fmt.Errorf("send chunk %d: no ACK for %v: %w", base, IdleTimeout, os.ErrDeadlineExceeded)
			}
			backOff := false
			for _, chunk := range pending {
				if chunk.lost || now.Before(chunk.deadline) {
					continue
				}
				chunk.lost = true
				window.onLoss(base, next)
				// Packets sent before the last backoff belong to the same outage.
				backOff = backOff || chunk.sentAt.After(lastBackoff)
			}
			if backOff {
				s.rtt.backOff()
				lastBackoff = now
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
		// Even a duplicate ACK proves that the receiver is still there.
		lastAck = time.Now()
		newlyConfirmed := s.confirm(pending, reply, lastAck)
		// Acknowledgments during recovery complete old work without growing the window.
		window.onAck(base, newlyConfirmed)
		for base < next && pending[base] == nil {
			base++
		}
		if markSkipped(pending) {
			window.onLoss(base, next)
		}
		if report != nil {
			report(Progress{
				Bytes: s.ackedBytes, Total: s.fileSize,
				RTT: s.rtt.srtt, Window: window.size,
				Retransmits: s.sendCount - uint64(next),
			})
		}
	}
	return nil
}

// confirm removes chunks covered by an ACK, updates the RTT estimate, and
// counts for each remaining chunk the confirmed packets sent after it.
func (s *sender) confirm(pending map[uint32]*pendingChunk, reply packet, now time.Time) uint32 {
	var confirmed []*pendingChunk
	for seq, chunk := range pending {
		if ackConfirms(reply, seq) {
			s.ackedBytes += uint64(len(chunk.wire) - headerSize)
			confirmed = append(confirmed, chunk)
			delete(pending, seq)
		}
	}

	var latest *pendingChunk
	ambiguous := false
	for _, chunk := range confirmed {
		if chunk.resent {
			// The ACK may be for an earlier copy, so its order proves nothing.
			ambiguous = true
			continue
		}
		if latest == nil || chunk.order > latest.order {
			latest = chunk
		}
		for _, other := range pending {
			if !other.lost && other.order < chunk.order {
				other.skipped++
			}
		}
	}
	// One ACK can confirm several chunks if earlier ACKs were lost. Only the
	// latest send could have triggered it.
	if latest != nil && !ambiguous {
		s.rtt.observe(now.Sub(latest.sentAt))
	}
	return uint32(len(confirmed))
}

// markSkipped marks chunks overtaken by enough confirmed packets as lost.
func markSkipped(pending map[uint32]*pendingChunk) bool {
	found := false
	for _, chunk := range pending {
		if !chunk.lost && chunk.skipped >= reorderThreshold {
			chunk.lost = true
			found = true
		}
	}
	return found
}

func inFlight(pending map[uint32]*pendingChunk) uint32 {
	var n uint32
	for _, chunk := range pending {
		if !chunk.lost {
			n++
		}
	}
	return n
}

func firstLost(pending map[uint32]*pendingChunk) *pendingChunk {
	var first *pendingChunk
	for _, chunk := range pending {
		if chunk.lost && (first == nil || chunk.seq < first.seq) {
			first = chunk
		}
	}
	return first
}

func (s *sender) readChunk(seq uint32) (*pendingChunk, error) {
	offset := uint64(seq) * chunkSize
	body := make([]byte, min(chunkSize, s.fileSize-offset))
	if _, err := s.file.ReadAt(body, int64(offset)); err != nil {
		return nil, fmt.Errorf("read chunk %d: %w", seq, err)
	}
	wire, err := marshalPacket(packet{kind: data, transferID: s.transferID, seq: seq, body: body})
	if err != nil {
		return nil, err
	}
	return &pendingChunk{seq: seq, wire: wire}, nil
}

func (s *sender) sendData(chunk *pendingChunk) error {
	if _, err := s.conn.WriteTo(chunk.wire, s.peer); err != nil {
		return fmt.Errorf("send chunk %d: %w", chunk.seq, err)
	}
	s.sendCount++
	chunk.resent = chunk.order != 0
	chunk.order = s.sendCount
	chunk.sentAt = time.Now()
	chunk.deadline = chunk.sentAt.Add(s.rtt.rto)
	chunk.skipped = 0
	chunk.lost = false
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
	// File verification takes longer than acknowledging a chunk, so allow more
	// attempts. Frequent retries recover a lost DONE while the receiver lingers.
	reply, err := s.sendAndWait(p, finishAttempts, replyTimeout, func(reply packet) bool {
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
