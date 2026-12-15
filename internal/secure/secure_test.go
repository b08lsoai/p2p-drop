package secure

import (
	"bytes"
	"testing"
)

func newPair(t *testing.T, secret Secret, senderID, receiverID string) (sender, receiver *Session) {
	t.Helper()
	sender, err := NewSession(secret, Sender, senderID, receiverID)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err = NewSession(secret, Receiver, receiverID, senderID)
	if err != nil {
		t.Fatal(err)
	}
	return sender, receiver
}

func TestSealOpen(t *testing.T) {
	sender, receiver := newPair(t, Secret{1}, "S", "R")
	want := []byte("some file data")
	for _, dir := range []struct{ from, to *Session }{{sender, receiver}, {receiver, sender}} {
		first, second := dir.from.Seal(want), dir.from.Seal(want)
		if bytes.Equal(first, second) || bytes.Contains(first, want) || len(first) != len(want)+Overhead {
			t.Fatalf("bad sealed datagrams %x and %x", first, second)
		}
		// UDP may reorder datagrams.
		for _, datagram := range [][]byte{second, first} {
			if got, err := dir.to.Open(datagram); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("Open = %q, %v", got, err)
			}
		}
		// A packet reflected to its author must not be accepted.
		if _, err := dir.from.Open(first); err == nil {
			t.Fatal("accepted its own packet")
		}
	}
}

func TestOpenRejectsForgery(t *testing.T) {
	sender, receiver := newPair(t, Secret{1}, "S", "R")
	valid := sender.Seal([]byte("data"))
	for i := range valid {
		changed := bytes.Clone(valid)
		changed[i] ^= 1
		if _, err := receiver.Open(changed); err == nil {
			t.Fatalf("accepted a datagram with byte %d changed", i)
		}
	}
	for n := range len(valid) {
		if _, err := receiver.Open(valid[:n]); err == nil {
			t.Fatalf("accepted a datagram cut to %d bytes", n)
		}
	}
}

func TestKeysDependOnSecretAndSession(t *testing.T) {
	sender, _ := newPair(t, Secret{1}, "S", "R")
	datagram := sender.Seal([]byte("data"))
	for name, pair := range map[string]struct {
		secret Secret
		s, r   string
	}{
		"other secret":       {Secret{2}, "S", "R"},
		"restarted sender":   {Secret{1}, "S2", "R"},
		"restarted receiver": {Secret{1}, "S", "R2"},
	} {
		_, receiver := newPair(t, pair.secret, pair.s, pair.r)
		if _, err := receiver.Open(datagram); err == nil {
			t.Errorf("%s: accepted a datagram from another session", name)
		}
	}
}
