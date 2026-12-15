package rendezvous

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"time"
)

const (
	signalingAttempts     = 5
	signalingReplyTimeout = time.Second
	waitPeerAttempts      = 600 // Ten minutes for the sender to enter the code.
)

var (
	ErrRoomNotFound = errors.New("room not found: check the code and that the receiver is still waiting")
	ErrRoomBusy     = errors.New("another sender has already joined this room")
	ErrRoomLost     = errors.New("the server no longer has this room")
)

// Peer tells Punch how to reach the other client.
type Peer struct {
	// Candidates holds the external address first, then private ones if both
	// clients share a LAN.
	Candidates []netip.AddrPort

	server     netip.AddrPort
	relayToken string
}

// Room identifies a room created by this receiver.
type Room struct {
	Code    string
	session string
}

// CreateRoom sends CREATE and returns the room from CREATED. The caller owns
// the UDP socket and can reuse it for the rest of the transfer.
func CreateRoom(conn net.PacketConn, serverAddr netip.AddrPort) (Room, error) {
	room := Room{session: rand.Text()}
	reply, err := requestRoom(conn, serverAddr, message{Type: create, Session: room.session, LocalAddrs: localAddrs(conn)}, created, signalingAttempts, func(reply message) (bool, error) {
		return reply.Type == created && validRoomCode(reply.RoomCode), nil
	})
	room.Code = reply.RoomCode
	return room, err
}

// JoinRoom sends JOIN and returns the receiver in that room.
func JoinRoom(conn net.PacketConn, serverAddr netip.AddrPort, roomCode string) (Peer, error) {
	return requestPeer(conn, serverAddr, message{Type: join, RoomCode: roomCode, LocalAddrs: localAddrs(conn)}, roomCode, signalingAttempts)
}

// WaitPeer polls for the sender using the socket that created the room.
func WaitPeer(conn net.PacketConn, serverAddr netip.AddrPort, room Room) (Peer, error) {
	return requestPeer(conn, serverAddr, message{Type: create, Session: room.session, LocalAddrs: localAddrs(conn)}, room.Code, waitPeerAttempts)
}

func requestPeer(conn net.PacketConn, serverAddr netip.AddrPort, request message, roomCode string, attempts int) (Peer, error) {
	if roomCode == "" {
		return Peer{}, errors.New("room code is required")
	}

	found := Peer{server: unmap(serverAddr)}
	_, err := requestRoom(conn, serverAddr, request, peer, attempts, func(reply message) (bool, error) {
		if reply.Type == created && request.Type == create && reply.RoomCode != roomCode {
			return false, ErrRoomLost // For example, the server was restarted.
		}
		if reply.RoomCode != roomCode {
			return false, nil
		}
		if reply.Type == failed && request.Type == join {
			switch reply.Reason {
			case roomNotFound:
				return false, ErrRoomNotFound
			case roomBusy:
				return false, ErrRoomBusy
			}
			return false, fmt.Errorf("server rejected JOIN: %q", reply.Reason)
		}
		if reply.Type != peer {
			return false, nil
		}
		addr, err := netip.ParseAddrPort(reply.PeerAddr)
		if err != nil || addr.Port() == 0 {
			return false, nil
		}
		found.relayToken = reply.RelayToken
		found.Candidates = append([]netip.AddrPort{unmap(addr)}, parseLocalAddrs(reply.LocalAddrs)...)
		return true, nil
	})
	if err != nil {
		return Peer{}, err
	}
	return found, nil
}

// requestRoom repeats a request until check accepts a reply or returns an error.
// check sees every well-formed message from the server; want names the expected
// one in error messages.
func requestRoom(conn net.PacketConn, serverAddr netip.AddrPort, request message, want messageType, attempts int, check func(message) (bool, error)) (message, error) {
	if !serverAddr.IsValid() || serverAddr.Port() == 0 {
		return message{}, fmt.Errorf("%s requires a valid UDP server address", request.Type)
	}
	wire, err := json.Marshal(request)
	if err != nil {
		return message{}, fmt.Errorf("encode %s: %w", request.Type, err)
	}

	target := net.UDPAddrFromAddrPort(serverAddr)
	buf := make([]byte, maxMessageSize+1)
	defer conn.SetReadDeadline(time.Time{})

	for attempt := 0; attempt < attempts; attempt++ {
		if _, err := conn.WriteTo(wire, target); err != nil {
			return message{}, fmt.Errorf("send %s: %w", request.Type, err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(signalingReplyTimeout)); err != nil {
			return message{}, fmt.Errorf("set %s deadline: %w", want, err)
		}

		for {
			n, from, err := conn.ReadFrom(buf)
			if errors.Is(err, os.ErrDeadlineExceeded) {
				break // Retry the same request from the same UDP socket.
			}
			if err != nil {
				return message{}, fmt.Errorf("read %s: %w", want, err)
			}
			addr, ok := from.(*net.UDPAddr)
			if !ok || addr == nil || n > maxMessageSize {
				continue
			}
			source := addr.AddrPort()
			if source.Port() != serverAddr.Port() || source.Addr().Unmap() != serverAddr.Addr().Unmap() {
				continue
			}

			var reply message
			if err := json.Unmarshal(buf[:n], &reply); err != nil {
				continue
			}
			accepted, err := check(reply)
			if err != nil {
				return message{}, err
			}
			if accepted {
				return reply, nil
			}
		}
	}
	return message{}, fmt.Errorf("waiting for %s after %d attempts: %w", want, attempts, os.ErrDeadlineExceeded)
}
