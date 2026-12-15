// Package secure encrypts datagrams between two clients that share a secret.
// The room server forwards or sees only ciphertext.
package secure

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

// A sealed datagram is the magic "PE", a version byte, an 8-byte big-endian
// packet counter, and AES-256-GCM output: ciphertext and a 16-byte tag.
// The first 11 bytes are authenticated but not encrypted.
const (
	magic0     = 'P'
	magic1     = 'E'
	version    = 1
	headerSize = 11
	tagSize    = 16

	// Overhead is how many bytes Seal adds to a packet.
	Overhead = headerSize + tagSize
)

// Secret is the part of the invitation that the server never sees.
type Secret [16]byte

// NewSecret returns 128 random bits, too many to guess offline.
func NewSecret() (Secret, error) {
	var s Secret
	if _, err := rand.Read(s[:]); err != nil {
		return Secret{}, fmt.Errorf("generate secret: %w", err)
	}
	return s, nil
}

// Role separates the two directions, so each has its own key.
type Role string

const (
	Sender   Role = "sender"
	Receiver Role = "receiver"
)

func (r Role) Peer() Role {
	if r == Sender {
		return Receiver
	}
	return Sender
}

// Session encrypts one connection.
type Session struct {
	seal    cipher.AEAD
	open    cipher.AEAD
	counter atomic.Uint64
}

// NewSession derives the keys from the secret and the random IDs both clients
// chose for this run. Fresh IDs give fresh keys, so counters can start from zero
// even if the same invitation is used again.
func NewSession(secret Secret, role Role, ownID, peerID string) (*Session, error) {
	senderID, receiverID := ownID, peerID
	if role == Receiver {
		senderID, receiverID = peerID, ownID
	}
	salt := sha256.Sum256([]byte(senderID + "|" + receiverID))
	newAEAD := func(from Role) (cipher.AEAD, error) {
		key, err := hkdf.Key(sha256.New, secret[:], salt[:], "p2p-drop v1 data from "+string(from), 32)
		if err != nil {
			return nil, fmt.Errorf("derive key: %w", err)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("create cipher: %w", err)
		}
		return cipher.NewGCM(block)
	}
	seal, err := newAEAD(role)
	if err != nil {
		return nil, err
	}
	open, err := newAEAD(role.Peer())
	if err != nil {
		return nil, err
	}
	return &Session{seal: seal, open: open}, nil
}

// Seal encrypts one packet. Every call uses a new counter, including calls for
// repeated packets: reusing a nonce with the same key would break AES-GCM.
func (s *Session) Seal(packet []byte) []byte {
	counter := s.counter.Add(1)
	buf := make([]byte, headerSize, headerSize+len(packet)+tagSize)
	buf[0], buf[1], buf[2] = magic0, magic1, version
	binary.BigEndian.PutUint64(buf[3:headerSize], counter)
	return s.seal.Seal(buf, nonce(buf), packet, buf)
}

// Open checks and decrypts a datagram. It does not track replays: RUDP handles
// a repeated packet as an ordinary duplicate, and keys differ between sessions.
func (s *Session) Open(datagram []byte) ([]byte, error) {
	if !IsSealed(datagram) || len(datagram) < Overhead || datagram[2] != version {
		return nil, errors.New("not a sealed datagram")
	}
	header := datagram[:headerSize]
	packet, err := s.open.Open(nil, nonce(header), datagram[headerSize:], header)
	if err != nil {
		return nil, errors.New("datagram failed authentication")
	}
	return packet, nil
}

// IsSealed reports whether a datagram looks sealed, by any version. It does not
// prove anything about its origin.
func IsSealed(datagram []byte) bool {
	return len(datagram) >= 2 && datagram[0] == magic0 && datagram[1] == magic1
}

func nonce(header []byte) []byte {
	var n [12]byte
	copy(n[4:], header[3:headerSize])
	return n[:]
}

// MAC authenticates a signaling message made of fields that contain no "|".
func MAC(secret Secret, fields ...string) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, secret[:], nil, "p2p-drop v1 signaling", 32)
	if err != nil {
		return nil, fmt.Errorf("derive key: %w", err)
	}
	h := hmac.New(sha256.New, key)
	h.Write([]byte(strings.Join(fields, "|")))
	return h.Sum(nil), nil
}
