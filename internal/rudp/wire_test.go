package rudp

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"
)

const exampleDatagram = "50440103000102030405060708090a0b0c0d0e0f00000002ccb3a250414243"

func TestMarshalPacket(t *testing.T) {
	transferID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	buf, err := marshalPacket(packet{kind: data, transferID: transferID, seq: 2, body: []byte("ABC")})
	if err != nil {
		t.Fatal(err)
	}
	if got := hex.EncodeToString(buf); got != exampleDatagram {
		t.Fatalf("got %s, want %s", got, exampleDatagram)
	}
}

func TestMarshalPacketRejectsOversizeBody(t *testing.T) {
	_, err := marshalPacket(packet{kind: data, body: make([]byte, chunkSize+1)})
	if err == nil {
		t.Fatal("expected an error for an oversized body")
	}
}

func TestUnmarshalPacket(t *testing.T) {
	buf, err := hex.DecodeString(exampleDatagram)
	if err != nil {
		t.Fatal(err)
	}
	got, err := unmarshalPacket(buf)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate reusing the UDP read buffer for the next datagram.
	buf[headerSize] = 'Z'
	wantTransferID := [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	if got.kind != data || got.transferID != wantTransferID || got.seq != 2 || string(got.body) != "ABC" {
		t.Fatalf("unexpected packet: %+v", got)
	}
}

func TestUnmarshalPacketRejectsInvalidDatagram(t *testing.T) {
	valid, err := hex.DecodeString(exampleDatagram)
	if err != nil {
		t.Fatal(err)
	}
	// Recompute the CRC after header changes so that only the named check can fail.
	withByte := func(index int, value byte) []byte {
		buf := bytes.Clone(valid)
		buf[index] = value
		binary.BigEndian.PutUint32(buf[24:28], packetChecksum(buf))
		return buf
	}
	corrupted := bytes.Clone(valid)
	corrupted[headerSize] ^= 1

	tests := []struct {
		name string
		buf  []byte
	}{
		{"short header", make([]byte, headerSize-1)},
		{"oversized datagram", make([]byte, datagramSize+1)},
		{"corrupted body", corrupted},
		{"wrong magic", withByte(0, '{')},
		{"other version", withByte(2, version+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := unmarshalPacket(tt.buf); err == nil {
				t.Fatal("expected an error for an invalid datagram")
			}
		})
	}
}
