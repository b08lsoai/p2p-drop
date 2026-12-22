package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"

	"p2p-drop/internal/rendezvous"
	"p2p-drop/internal/rudp"
)

const (
	usage               = "usage: p2p-drop <send|receive|serve> [options]"
	defaultSendAddr     = "127.0.0.1:8001"
	defaultReceiverAddr = "127.0.0.1:8002"
	defaultServerAddr   = "127.0.0.1:9000"
	anyAddr             = ":0"
)

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "send":
		return runSend(args[1:])
	case "receive":
		return runReceive(args[1:])
	case "serve":
		return runServe(args[1:])
	case "-h", "--help":
		fmt.Println(usage)
		return nil
	default:
		return fmt.Errorf("unknown command %q\n%s", args[0], usage)
	}
}

func runServe(args []string) error {
	flags := flag.NewFlagSet("p2p-drop serve", flag.ContinueOnError)
	listenAddr := flags.String("listen", defaultServerAddr, "UDP address for room signaling")
	relayMiB := flags.Int64("relay-limit", rendezvous.DefaultRelayLimit>>20, "MiB each room may send through the relay, 0 disables it")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("serve: unexpected argument %q", flags.Arg(0))
	}
	if *relayMiB < 0 || *relayMiB > 1<<40 {
		return errors.New("serve: -relay-limit is out of range")
	}

	conn, err := net.ListenPacket("udp", *listenAddr)
	if err != nil {
		return fmt.Errorf("open signaling socket: %w", err)
	}
	defer conn.Close()

	fmt.Printf("Rendezvous listening on %s\n", conn.LocalAddr())
	return rendezvous.Serve(conn, *relayMiB<<20)
}

func runSend(args []string) error {
	flags := flag.NewFlagSet("p2p-drop send", flag.ContinueOnError)
	filePath := flags.String("file", "", "file to send")
	listenAddr := flags.String("listen", defaultSendAddr, "local UDP address")
	peerAddr := flags.String("peer", defaultReceiverAddr, "receiver UDP address for a transfer without a server")
	serverAddr := flags.String("server", "", "room server UDP address")
	code := flags.String("code", "", "code printed by the receiver")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("send: unexpected argument %q", flags.Arg(0))
	}
	if *filePath == "" {
		return errors.New("send: -file is required")
	}
	if (*serverAddr == "") != (*code == "") {
		return errors.New("send: -server and -code must be used together")
	}
	if *serverAddr != "" {
		if isSet(flags, "peer") {
			return errors.New("send: -peer cannot be combined with -server")
		}
		if !isSet(flags, "listen") {
			*listenAddr = anyAddr
		}
		return sendToRoom(*filePath, *listenAddr, *serverAddr, *code)
	}

	peer, err := net.ResolveUDPAddr("udp", *peerAddr)
	if err != nil {
		return fmt.Errorf("resolve receiver address: %w", err)
	}
	if peer.Port == 0 {
		return errors.New("send: -peer must include a nonzero port")
	}
	file, err := os.Open(*filePath)
	if err != nil {
		return fmt.Errorf("open input file: %w", err)
	}
	defer file.Close()

	conn, err := net.ListenPacket("udp", *listenAddr)
	if err != nil {
		return fmt.Errorf("open sending socket: %w", err)
	}
	defer conn.Close()

	upload, err := rudp.Prepare(file)
	if err != nil {
		return err
	}
	fmt.Printf("Direct UDP to %s (unencrypted)\n", peer)
	return sendFile(conn, peer, upload, *filePath)
}

func runReceive(args []string) error {
	flags := flag.NewFlagSet("p2p-drop receive", flag.ContinueOnError)
	outputPath := flags.String("out", "", "path for the received file")
	listenAddr := flags.String("listen", defaultReceiverAddr, "local UDP address")
	serverAddr := flags.String("server", "", "room server UDP address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("receive: unexpected argument %q", flags.Arg(0))
	}
	if *outputPath == "" {
		return errors.New("receive: -out is required")
	}
	if *serverAddr != "" {
		if !isSet(flags, "listen") {
			*listenAddr = anyAddr
		}
		return receiveFromRoom(*outputPath, *listenAddr, *serverAddr)
	}

	conn, err := net.ListenPacket("udp", *listenAddr)
	if err != nil {
		return fmt.Errorf("open receiving socket: %w", err)
	}
	defer conn.Close()

	file, err := createOutput(*outputPath)
	if err != nil {
		return err
	}
	fmt.Printf("Listening on %s\n", conn.LocalAddr())
	fmt.Println("Direct UDP (unencrypted)")
	return receiveFile(conn, file, *outputPath)
}

// createOutput uses O_EXCL to protect an existing file from being overwritten.
func createOutput(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create output file: %w", err)
	}
	return file, nil
}

func sendFile(conn net.PacketConn, peer net.Addr, upload *rudp.Upload, path string) error {
	fmt.Printf("\nSending %s\n", path)
	var progress progressBar
	if err := upload.SendWithProgress(conn, peer, progress.update); err != nil {
		return err
	}
	fmt.Println("✓ SHA-256 verified by receiver")
	fmt.Printf("Sent %s\n", path)
	return nil
}

// receiveFile closes the file and removes it if the transfer fails.
func receiveFile(conn net.PacketConn, file *os.File, path string) error {
	fmt.Printf("\nReceiving %s\n", path)
	var progress progressBar
	if err := rudp.ReceiveWithProgress(conn, file, progress.update); err != nil {
		return errors.Join(err, file.Close(), os.Remove(path))
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close output file: %w", err)
	}
	fmt.Println("✓ SHA-256 verified")
	fmt.Printf("Received %s\n", path)
	return nil
}

func isSet(flags *flag.FlagSet, name string) bool {
	found := false
	flags.Visit(func(f *flag.Flag) { found = found || f.Name == name })
	return found
}
