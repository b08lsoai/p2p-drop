package rendezvous

import (
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"time"

	"p2p-drop/internal/secure"
)

const (
	// The receiver repeats CREATE every second while it waits, so a silent
	// room means that the receiver is gone or both clients have met.
	roomTimeout   = 30 * time.Second
	sweepInterval = time.Second
	maxRooms      = 10000 // Bounds memory under a flood of CREATE requests.
	maxSessionLen = 64
)

type room struct {
	session      string
	lastSeen     time.Time
	receiverAddr netip.AddrPort
	senderAddr   netip.AddrPort

	receiverLocal []netip.AddrPort
	senderLocal   []netip.AddrPort

	receiverToken, senderToken string
	receiverReady, senderReady bool
	relayed                    int64 // Bytes forwarded in both directions.
	limitReported              bool
}

type response struct {
	to      netip.AddrPort
	message message
}

type server struct {
	rooms           map[string]*room
	codesByReceiver map[netip.AddrPort]string
	codesBySender   map[netip.AddrPort]string
	relayLimit      int64
	lastSweep       time.Time
	limiter         rateLimiter
}

// Serve handles signaling and relaying on an open UDP socket, which the caller
// owns. Each room may relay up to relayLimit bytes; zero disables the relay.
func Serve(conn net.PacketConn, relayLimit int64) error {
	s := server{relayLimit: relayLimit}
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

		source, ok := addrPort(from)
		if !ok || !source.IsValid() || source.Port() == 0 {
			continue
		}
		now := time.Now()
		s.sweep(now)
		if secure.IsSealed(buf[:n]) {
			if err := s.relay(conn, buf[:n], source, now); err != nil {
				return closedOr(err)
			}
			continue
		}
		// No reply here: answering a flood would only double it.
		if !s.limiter.allow(source.Addr(), now) {
			continue
		}
		var request message
		if err := json.Unmarshal(buf[:n], &request); err != nil || request.PeerAddr != "" {
			continue
		}
		local := parseLocalAddrs(request.LocalAddrs)

		var replies []response
		switch request.Type {
		case create:
			if request.RoomCode != "" || len(request.Session) > maxSessionLen {
				continue
			}
			reply, err := s.handleCreate(source, request.Session, local)
			if err != nil {
				log.Printf("CREATE from %v: %v", source, err)
				continue
			}
			replies = []response{{to: source, message: reply}}
			if r := s.rooms[reply.RoomCode]; r.senderAddr.IsValid() {
				replies = append(replies, r.peerForReceiver(reply.RoomCode))
			}
		case join:
			if request.RoomCode != "" {
				replies = s.handleJoin(request.RoomCode, source, local)
			}
		case relay:
			s.handleRelay(request.RoomCode, request.RelayToken, source)
		case punch, punchAck:
			if err := s.relay(conn, buf[:n], source, now); err != nil {
				return closedOr(err)
			}
		}
		if err := sendAll(conn, replies); err != nil {
			return closedOr(err)
		}
	}
}

// relay forwards one datagram unchanged to the other client of the room.
func (s *server) relay(conn net.PacketConn, datagram []byte, from netip.AddrPort, now time.Time) error {
	to, notices, ok := s.forward(from, len(datagram))
	if !ok {
		return sendAll(conn, notices)
	}
	_, r := s.roomOf(from)
	r.lastSeen = now
	return send(conn, datagram, to)
}

func sendAll(conn net.PacketConn, replies []response) error {
	for _, reply := range replies {
		wire, err := json.Marshal(reply.message)
		if err != nil {
			return fmt.Errorf("encode %s: %w", reply.message.Type, err)
		}
		if err := send(conn, wire, reply.to); err != nil {
			return err
		}
	}
	return nil
}

// send returns an error only if the socket is closed. One unreachable client
// must not stop the server for the others.
func send(conn net.PacketConn, datagram []byte, to netip.AddrPort) error {
	_, err := conn.WriteTo(datagram, net.UDPAddrFromAddrPort(to))
	if errors.Is(err, net.ErrClosed) {
		return err
	}
	if err != nil {
		log.Printf("send to %v: %v", to, err)
	}
	return nil
}

// closedOr treats a closed socket as a normal stop.
func closedOr(err error) error {
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// sweep drops rooms whose clients sent nothing for roomTimeout and idle rate limits.
func (s *server) sweep(now time.Time) {
	if now.Sub(s.lastSweep) < sweepInterval {
		return
	}
	s.lastSweep = now
	s.limiter.sweep(now)
	for code, r := range s.rooms {
		if now.Sub(r.lastSeen) >= roomTimeout {
			s.removeRoom(code)
		}
	}
}

func (s *server) removeRoom(code string) {
	r := s.rooms[code]
	delete(s.codesByReceiver, r.receiverAddr)
	if s.codesBySender[r.senderAddr] == code {
		delete(s.codesBySender, r.senderAddr)
	}
	delete(s.rooms, code)
}

// handleCreate uses the source address observed by the UDP socket.
func (s *server) handleCreate(from netip.AddrPort, session string, local []netip.AddrPort) (message, error) {
	if !from.IsValid() || from.Port() == 0 {
		return message{}, errors.New("CREATE requires a valid UDP source address")
	}

	// A repeated CREATE can mean the first CREATED reply was lost.
	if code, exists := s.codesByReceiver[from]; exists {
		r := s.rooms[code]
		if r.session == session {
			r.lastSeen = time.Now()
			return message{Type: created, RoomCode: code}, nil
		}
		// The receiver was restarted. Its old room could still name an old sender.
		s.removeRoom(code)
	}
	if len(s.rooms) >= maxRooms {
		return message{}, errors.New("too many rooms")
	}
	if s.rooms == nil {
		s.rooms = make(map[string]*room)
		s.codesByReceiver = make(map[netip.AddrPort]string)
		s.codesBySender = make(map[netip.AddrPort]string)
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

		s.rooms[code] = &room{session: session, lastSeen: time.Now(), receiverAddr: from, receiverLocal: local, receiverToken: rand.Text(), senderToken: rand.Text()}
		s.codesByReceiver[from] = code
		return message{Type: created, RoomCode: code}, nil
	}
}

// handleJoin returns each participant's PEER message and its destination,
// or an ERROR for the client that cannot join.
func (s *server) handleJoin(code string, from netip.AddrPort, local []netip.AddrPort) []response {
	r, exists := s.rooms[code]
	if !from.IsValid() || from.Port() == 0 {
		return nil
	}
	if !exists {
		return []response{errorResponse(from, code, roomNotFound)}
	}
	if from == r.receiverAddr {
		return nil
	}
	// A repeated JOIN from the same sender can request both replies again.
	if r.senderAddr.IsValid() && r.senderAddr != from {
		return []response{errorResponse(from, code, roomBusy)}
	}

	r.senderAddr = from
	r.senderLocal = local
	r.lastSeen = time.Now()
	s.codesBySender[from] = code
	return []response{
		r.peerForReceiver(code),
		r.peerForSender(code),
	}
}

func (r *room) peerForReceiver(code string) response {
	return peerResponse(r.receiverAddr, r.senderAddr, r.senderLocal, code, r.receiverToken)
}

func (r *room) peerForSender(code string) response {
	return peerResponse(r.senderAddr, r.receiverAddr, r.receiverLocal, code, r.senderToken)
}

// peerResponse reveals private addresses only to a client behind the same
// external IP. For anyone else they are useless and expose the home network.
func peerResponse(to, other netip.AddrPort, local []netip.AddrPort, code, token string) response {
	m := message{Type: peer, RoomCode: code, PeerAddr: other.String(), RelayToken: token}
	if to.Addr() == other.Addr() {
		for _, addr := range local {
			m.LocalAddrs = append(m.LocalAddrs, addr.String())
		}
	}
	return response{to: to, message: m}
}

func errorResponse(to netip.AddrPort, code, reason string) response {
	return response{to: to, message: message{Type: failed, RoomCode: code, Reason: reason}}
}
