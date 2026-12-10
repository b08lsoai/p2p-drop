package rendezvous

import (
	"crypto/rand"
	"encoding/base32"
	"errors"
	"fmt"
	"net/netip"
)

type room struct {
	receiverAddr netip.AddrPort
}

type server struct {
	rooms           map[string]room
	codesByReceiver map[netip.AddrPort]string
}

// handleCreate uses the source address observed by the UDP socket.
func (s *server) handleCreate(from netip.AddrPort) (message, error) {
	if !from.IsValid() || from.Port() == 0 {
		return message{}, errors.New("CREATE requires a valid UDP source address")
	}

	// A repeated CREATE can mean the first CREATED reply was lost.
	if code, exists := s.codesByReceiver[from]; exists {
		return message{Type: created, RoomCode: code}, nil
	}
	if s.rooms == nil {
		s.rooms = make(map[string]room)
		s.codesByReceiver = make(map[netip.AddrPort]string)
	}

	var random [5]byte // Encodes to eight Base32 characters.
	for {
		if _, err := rand.Read(random[:]); err != nil {
			return message{}, fmt.Errorf("generate room code: %w", err)
		}
		code := base32.StdEncoding.EncodeToString(random[:])
		if _, exists := s.rooms[code]; exists {
			continue
		}

		s.rooms[code] = room{receiverAddr: from}
		s.codesByReceiver[from] = code
		return message{Type: created, RoomCode: code}, nil
	}
}
