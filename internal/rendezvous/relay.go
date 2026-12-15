package rendezvous

import (
	"crypto/subtle"
	"net/netip"
)

// DefaultRelayLimit is how many bytes one room may pass through the relay.
const DefaultRelayLimit = 1 << 30

// Clients that cannot reach each other send PUNCH and sealed packets to the
// server, which passes them to the other client of the room unchanged. It
// cannot read them and does not store them.
//
// Each client first sends RELAY with the token from its PEER message. The token
// proves that the client receives packets at its address, so a room cannot
// direct traffic at an address that someone has forged.

// handleRelay marks the client as ready to receive relayed packets.
func (s *server) handleRelay(code, token string, from netip.AddrPort) {
	r := s.rooms[code]
	if r == nil {
		return
	}
	switch {
	case from == r.receiverAddr && sameToken(token, r.receiverToken):
		r.receiverReady = true
	case from == r.senderAddr && sameToken(token, r.senderToken):
		r.senderReady = true
	}
}

// forward returns where to send a packet from a client. It returns false if
// the relay is disabled, there is no such room, a client is not ready, or the
// room used up its limit.
func (s *server) forward(from netip.AddrPort, size int) (to netip.AddrPort, notices []response, ok bool) {
	code, r := s.roomOf(from)
	if s.relayLimit == 0 || r == nil || !r.receiverReady || !r.senderReady {
		return netip.AddrPort{}, nil, false
	}
	if r.relayed+int64(size) > s.relayLimit {
		if r.limitReported {
			return netip.AddrPort{}, nil, false
		}
		r.limitReported = true
		return netip.AddrPort{}, []response{
			errorResponse(r.receiverAddr, code, relayLimit),
			errorResponse(r.senderAddr, code, relayLimit),
		}, false
	}
	r.relayed += int64(size)
	if from == r.receiverAddr {
		return r.senderAddr, nil, true
	}
	return r.receiverAddr, nil, true
}

func (s *server) roomOf(addr netip.AddrPort) (string, *room) {
	code, exists := s.codesByReceiver[addr]
	if !exists {
		code = s.codesBySender[addr]
	}
	return code, s.rooms[code]
}

func sameToken(a, b string) bool {
	return b != "" && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}
