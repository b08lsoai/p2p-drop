package rudp

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"time"
)

const (
	sendAttempts = 5
	replyTimeout = 300 * time.Millisecond
)

type sender struct {
	conn       net.PacketConn
	peer       net.Addr
	file       *os.File
	transferID [16]byte
	fileSize   uint64
}

// startTransfer sends START up to five times, waiting up to 300 ms for READY each time.
func (s *sender) startTransfer() error {
	p, err := s.prepareStart()
	if err != nil {
		return err
	}
	if err := s.sendAndWait(p, ready, 0, 0); err != nil {
		return fmt.Errorf("START handshake: %w", err)
	}
	return nil
}

// Reuse the read buffer after sendChunk has received an ACK.
func (s *sender) sendChunks() error {
	if s.file == nil {
		return errors.New("send DATA: input file is not open")
	}

	buf := make([]byte, chunkSize)
	for offset := uint64(0); offset < s.fileSize; offset += chunkSize {
		seq := uint32(offset / chunkSize)
		// The last chunk may be shorter than the buffer.
		chunk := buf[:min(chunkSize, s.fileSize-offset)]
		if _, err := s.file.ReadAt(chunk, int64(offset)); err != nil {
			return fmt.Errorf("read chunk %d: %w", seq, err)
		}
		if err := s.sendChunk(seq, chunk); err != nil {
			return err
		}
	}
	return nil
}

func (s *sender) sendChunk(seq uint32, body []byte) error {
	if len(body) == 0 || seq == math.MaxUint32 {
		return fmt.Errorf("invalid DATA chunk %d with %d bytes", seq, len(body))
	}

	p := packet{kind: data, transferID: s.transferID, seq: seq, body: body}
	// ACK carries the first missing index, so seq+1 confirms this chunk.
	if err := s.sendAndWait(p, ack, seq+1, bitmapSize); err != nil {
		return fmt.Errorf("send chunk %d: %w", seq, err)
	}
	return nil
}

func (s *sender) sendAndWait(p packet, wantKind kind, wantSeq uint32, wantBodySize int) error {
	if s.peer == nil {
		return errors.New("peer address is missing")
	}
	// Encode once so every retry sends the same bytes.
	wire, err := marshalPacket(p)
	if err != nil {
		return err
	}

	buf := make([]byte, datagramSize+1)
	// Clear the read deadline before the next exchange.
	defer s.conn.SetReadDeadline(time.Time{})
	for attempt := 0; attempt < sendAttempts; attempt++ {
		if _, err := s.conn.WriteTo(wire, s.peer); err != nil {
			return fmt.Errorf("write datagram: %w", err)
		}
		// Unrelated packets do not extend the wait for a reply.
		if err := s.conn.SetReadDeadline(time.Now().Add(replyTimeout)); err != nil {
			return fmt.Errorf("set reply deadline: %w", err)
		}

		for {
			n, from, err := s.conn.ReadFrom(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break // Retry the same packet.
			}
			if err != nil {
				return fmt.Errorf("read reply: %w", err)
			}
			if from.String() != s.peer.String() {
				continue
			}
			reply, err := unmarshalPacket(buf[:n])
			if err != nil {
				continue
			}
			if reply.kind == wantKind && reply.transferID == p.transferID &&
				reply.seq == wantSeq && len(reply.body) == wantBodySize {
				return nil
			}
		}
	}
	return fmt.Errorf("no matching reply after %d attempts: %w", sendAttempts, os.ErrDeadlineExceeded)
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
