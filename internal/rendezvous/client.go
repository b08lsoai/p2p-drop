package rendezvous

import (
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
	waitPeerAttempts      = 120
)

// CreateRoom sends CREATE and returns the code from CREATED. The caller owns
// the UDP socket and can reuse it for the rest of the transfer.
func CreateRoom(conn net.PacketConn, serverAddr netip.AddrPort) (string, error) {
	reply, err := requestRoom(conn, serverAddr, message{Type: create}, created, signalingAttempts, func(reply message) bool {
		return reply.RoomCode != "" && reply.PeerAddr == ""
	})
	return reply.RoomCode, err
}

// JoinRoom sends JOIN and returns the address of the receiver in that room.
func JoinRoom(conn net.PacketConn, serverAddr netip.AddrPort, roomCode string) (netip.AddrPort, error) {
	return requestPeer(conn, serverAddr, message{Type: join, RoomCode: roomCode}, roomCode, signalingAttempts)
}

// WaitPeer polls for the sender's address using the socket that created the room.
func WaitPeer(conn net.PacketConn, serverAddr netip.AddrPort, roomCode string) (netip.AddrPort, error) {
	return requestPeer(conn, serverAddr, message{Type: create}, roomCode, waitPeerAttempts)
}

func requestPeer(conn net.PacketConn, serverAddr netip.AddrPort, request message, roomCode string, attempts int) (netip.AddrPort, error) {
	if roomCode == "" {
		return netip.AddrPort{}, errors.New("room code is required")
	}

	var peerAddr netip.AddrPort
	_, err := requestRoom(conn, serverAddr, request, peer, attempts, func(reply message) bool {
		if reply.RoomCode != roomCode {
			return false
		}
		addr, err := netip.ParseAddrPort(reply.PeerAddr)
		if err != nil || addr.Port() == 0 {
			return false
		}
		peerAddr = addr
		return true
	})
	return peerAddr, err
}

func requestRoom(conn net.PacketConn, serverAddr netip.AddrPort, request message, want messageType, attempts int, validReply func(message) bool) (message, error) {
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
			if err := json.Unmarshal(buf[:n], &reply); err != nil || reply.Type != want || !validReply(reply) {
				continue
			}
			return reply, nil
		}
	}
	return message{}, fmt.Errorf("waiting for %s after %d attempts: %w", want, attempts, os.ErrDeadlineExceeded)
}
