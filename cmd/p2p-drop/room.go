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

// sendToRoom joins a room by code and sends the file over a direct path.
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

	candidates, err := rendezvous.JoinRoom(conn, server, invite.RoomCode)
	if err != nil {
		return fmt.Errorf("join room: %w", err)
	}
	direct, peer, err := connect(conn, candidates, invite, secure.Sender)
	if err != nil {
		return err
	}
	if err := upload.Send(direct, net.UDPAddrFromAddrPort(peer)); err != nil {
		return err
	}
	fmt.Printf("Sent %s\n", filePath)
	return nil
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
	fmt.Printf("Code: %s\nWaiting for the sender\n", invite)
	candidates, err := rendezvous.WaitPeer(conn, server, room)
	if err != nil {
		return fmt.Errorf("wait for sender: %w", err)
	}
	direct, _, err := connect(conn, candidates, invite, secure.Receiver)
	if err != nil {
		return err
	}

	file, err := createOutput(outputPath)
	if err != nil {
		return err
	}
	// The sender is already connected, so START must arrive soon.
	if err := direct.SetReadDeadline(time.Now().Add(rudp.IdleTimeout)); err != nil {
		return errors.Join(fmt.Errorf("set START deadline: %w", err), file.Close(), os.Remove(outputPath))
	}
	return receiveFile(direct, file, outputPath)
}

func connect(conn net.PacketConn, candidates []netip.AddrPort, invite rendezvous.Invite, role secure.Role) (*rendezvous.PeerConn, netip.AddrPort, error) {
	fmt.Printf("Connecting to %v\n", candidates)
	direct, peer, err := rendezvous.Punch(conn, candidates, invite, role)
	if err != nil {
		return nil, netip.AddrPort{}, fmt.Errorf("connect to peer: %w", err)
	}
	fmt.Printf("Connected directly to %s\n", peer)
	return direct, peer, nil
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
	return conn, server.AddrPort(), nil
}
