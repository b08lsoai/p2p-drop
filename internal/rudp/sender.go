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
	startAttempts     = 5
	startReplyTimeout = 300 * time.Millisecond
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
	if s.peer == nil {
		return errors.New("send START: peer address is missing")
	}
	p, err := s.prepareStart()
	if err != nil {
		return err
	}
	// Encode once so every retry sends the same transfer ID and metadata.
	wire, err := marshalPacket(p)
	if err != nil {
		return err
	}

	buf := make([]byte, datagramSize+1)
	// Clear the handshake deadline when this step ends.
	defer s.conn.SetReadDeadline(time.Time{})
	for attempt := 0; attempt < startAttempts; attempt++ {
		if _, err := s.conn.WriteTo(wire, s.peer); err != nil {
			return fmt.Errorf("send START: %w", err)
		}
		// Unrelated packets do not extend the wait for READY.
		if err := s.conn.SetReadDeadline(time.Now().Add(startReplyTimeout)); err != nil {
			return fmt.Errorf("set READY deadline: %w", err)
		}

		for {
			n, from, err := s.conn.ReadFrom(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break // Retry the same START.
			}
			if err != nil {
				return fmt.Errorf("read READY: %w", err)
			}
			if from.String() != s.peer.String() {
				continue
			}
			reply, err := unmarshalPacket(buf[:n])
			if err != nil {
				continue
			}
			if reply.kind == ready && reply.transferID == s.transferID && reply.seq == 0 && len(reply.body) == 0 {
				return nil
			}
		}
	}
	return fmt.Errorf("waiting for READY after %d START attempts: %w", startAttempts, os.ErrDeadlineExceeded)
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
