package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/netip"
	"os"
	"time"

	"p2p-drop/internal/rendezvous"
	"p2p-drop/internal/rudp"
	"p2p-drop/internal/secure"
)

// sendToRoom joins a room by code and sends the file directly or over the relay.
func sendToRoom(filePath, listenAddr, serverAddr, code string) error {
	invite, err := rendezvous.ParseInvite(code)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("open input file: %w", err)
	}
	defer file.Close()
	upload, err := rudp.Prepare(file)
	if err != nil {
		return err
	}

	conn, server, err := openRoomSocket(listenAddr, serverAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	peer, err := rendezvous.JoinRoom(conn, server, invite.RoomCode)
	if err != nil {
		return fmt.Errorf("join room: %w", err)
	}
	fmt.Println("✓ Room joined")
	peerConn, peerAddr, err := connect(conn, server, peer, invite, secure.Sender)
	if err != nil {
		return err
	}
	return sendFile(peerConn, net.UDPAddrFromAddrPort(peerAddr), upload, filePath)
}

// receiveFromRoom creates a room, prints its code, and receives one file.
func receiveFromRoom(outputPath, listenAddr, serverAddr string) error {
	// Report a taken name before the user shares the code. The file itself is
	// created later, so an interrupted wait leaves nothing behind.
	if _, err := os.Lstat(outputPath); err == nil {
		return fmt.Errorf("create output file: %s: %w", outputPath, fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("check output file: %w", err)
	}

	secret, err := secure.NewSecret()
	if err != nil {
		return err
	}
	conn, server, err := openRoomSocket(listenAddr, serverAddr)
	if err != nil {
		return err
	}
	defer conn.Close()

	room, err := rendezvous.CreateRoom(conn, server)
	if err != nil {
		return fmt.Errorf("create room: %w", err)
	}
	invite := rendezvous.Invite{RoomCode: room.Code, Secret: secret}
	fmt.Println("✓ Room created")
	fmt.Printf("Code: %s\nWaiting for the sender\n", invite)
	peer, err := rendezvous.WaitPeer(conn, server, room)
	if err != nil {
		return fmt.Errorf("wait for sender: %w", err)
	}
	fmt.Println("✓ Sender joined")
	peerConn, _, err := connect(conn, server, peer, invite, secure.Receiver)
	if err != nil {
		return err
	}

	file, err := createOutput(outputPath)
	if err != nil {
		return err
	}
	// The sender is already connected, so START must arrive soon.
	if err := peerConn.SetReadDeadline(time.Now().Add(rudp.IdleTimeout)); err != nil {
		return errors.Join(fmt.Errorf("set START deadline: %w", err), file.Close(), os.Remove(outputPath))
	}
	return receiveFile(peerConn, file, outputPath)
}

func connect(conn net.PacketConn, server netip.AddrPort, peer rendezvous.Peer, invite rendezvous.Invite, role secure.Role) (*rendezvous.PeerConn, netip.AddrPort, error) {
	fmt.Println("Connecting to peer…")
	peerConn, addr, err := rendezvous.Punch(conn, peer, invite, role)
	if err != nil {
		return nil, netip.AddrPort{}, fmt.Errorf("connect to peer: %w", err)
	}
	if addr == server {
		fmt.Printf("✓ Relay connection established (%s)\n", addr)
	} else {
		fmt.Printf("✓ Direct connection established (%s)\n", addr)
	}
	fmt.Println("✓ Encryption enabled (AES-256-GCM)")
	return peerConn, addr, nil
}

// openRoomSocket opens the one socket used for the server and the peer. A NAT
// would give a second socket another external port.
func openRoomSocket(listenAddr, serverAddr string) (net.PacketConn, netip.AddrPort, error) {
	server, err := net.ResolveUDPAddr("udp", serverAddr)
	if err != nil {
		return nil, netip.AddrPort{}, fmt.Errorf("resolve server address: %w", err)
	}
	conn, err := net.ListenPacket("udp", listenAddr)
	if err != nil {
		return nil, netip.AddrPort{}, fmt.Errorf("open UDP socket: %w", err)
	}
	addr := server.AddrPort()
	return conn, netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()), nil
}
