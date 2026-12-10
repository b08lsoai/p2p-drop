package rendezvous

import (
	"net/netip"
	"testing"
)

func TestHandleCreate(t *testing.T) {
	var s server
	receiver := netip.MustParseAddrPort("127.0.0.1:8002")
	reply, err := s.handleCreate(receiver)
	if err != nil || reply.Type != created || len(reply.RoomCode) != 8 {
		t.Fatalf("CREATE reply = %+v, error = %v", reply, err)
	}
	if got := s.rooms[reply.RoomCode].receiverAddr; got != receiver {
		t.Fatalf("stored receiver = %v, want %v", got, receiver)
	}

	retry, err := s.handleCreate(receiver)
	if err != nil || retry != reply || len(s.rooms) != 1 {
		t.Fatalf("retry reply = %+v, want %+v, rooms = %d, error = %v", retry, reply, len(s.rooms), err)
	}

	other := netip.MustParseAddrPort("127.0.0.1:8003")
	second, err := s.handleCreate(other)
	if err != nil || second.RoomCode == reply.RoomCode || s.rooms[second.RoomCode].receiverAddr != other {
		t.Fatalf("CREATE for %v reply = %+v, error = %v", other, second, err)
	}
}

func TestHandleCreateRejectsMissingPort(t *testing.T) {
	var s server
	from := netip.MustParseAddrPort("127.0.0.1:0")
	if _, err := s.handleCreate(from); err == nil || len(s.rooms) != 0 {
		t.Fatalf("CREATE accepted an invalid source address, error = %v", err)
	}
}
