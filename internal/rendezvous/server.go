package rendezvous

import (
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
)

type room struct {
	receiverAddr netip.AddrPort
	senderAddr   netip.AddrPort
}

type response struct {
	to      netip.AddrPort
	message message
}

type server struct {
	rooms           map[string]room
	codesByReceiver map[netip.AddrPort]string
}

// Serve handles signaling on an open UDP socket, which the caller owns.
func Serve(conn net.PacketConn) error {
	var s server
	// The extra byte lets us detect truncated oversized datagrams.
	buf := make([]byte, maxMessageSize+1)
	for {
		n, from, err := conn.ReadFrom(buf)
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read signaling datagram: %w", err)
		}
		if n > maxMessageSize {
			continue
		}

		var request message
		if err := json.Unmarshal(buf[:n], &request); err != nil || request.PeerAddr != "" {
			continue
		}
		addr, ok := from.(*net.UDPAddr)
		if !ok || addr == nil {
			continue
		}
		source := addr.AddrPort()
		if !source.IsValid() || source.Port() == 0 {
			continue
		}
		source = netip.AddrPortFrom(source.Addr().Unmap(), source.Port())

		var replies []response
		switch request.Type {
		case create:
			if request.RoomCode != "" {
				continue
			}
			reply, err := s.handleCreate(source)
			if err != nil {
				return err
			}
			replies = []response{{to: source, message: reply}}
			if r := s.rooms[reply.RoomCode]; r.senderAddr.IsValid() {
				replies = append(replies, peerResponse(r.receiverAddr, r.senderAddr, reply.RoomCode))
			}
		case join:
			if request.RoomCode != "" {
				replies = s.handleJoin(request.RoomCode, source)
			}
		}
		for _, reply := range replies {
			wire, err := json.Marshal(reply.message)
			if err != nil {
				return fmt.Errorf("encode %s: %w", reply.message.Type, err)
			}
			if _, err := conn.WriteTo(wire, net.UDPAddrFromAddrPort(reply.to)); err != nil {
				if errors.Is(err, net.ErrClosed) {
					return nil
				}
				return fmt.Errorf("send %s: %w", reply.message.Type, err)
			}
		}
	}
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

// handleJoin returns each participant's PEER message and its destination.
func (s *server) handleJoin(code string, from netip.AddrPort) []response {
	r, exists := s.rooms[code]
	if !exists || !from.IsValid() || from.Port() == 0 || from == r.receiverAddr {
		return nil
	}
	// A repeated JOIN from the same sender can request both replies again.
	if r.senderAddr.IsValid() && r.senderAddr != from {
		return nil
	}

	r.senderAddr = from
	s.rooms[code] = r
	return []response{
		peerResponse(r.receiverAddr, r.senderAddr, code),
		peerResponse(r.senderAddr, r.receiverAddr, code),
	}
}

func peerResponse(to, other netip.AddrPort, code string) response {
	return response{to: to, message: message{Type: peer, RoomCode: code, PeerAddr: other.String()}}
}
