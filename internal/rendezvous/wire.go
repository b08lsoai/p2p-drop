package rendezvous

const maxMessageSize = 1200

type messageType string

const (
	create  messageType = "CREATE"  // Receiver asks the server to create a room.
	created messageType = "CREATED" // Server returns the room code.
	join    messageType = "JOIN"    // Sender joins a room by code.
	peer    messageType = "PEER"    // Server tells a client where to reach the other client.
)

// Each signaling datagram contains one JSON object. CREATE carries only type.
// CREATED and JOIN also carry room_code. PEER carries both room_code and
// peer_addr, the other client's IP:port as observed by the server.
// After JOIN, the receiver's next CREATE also gets a PEER reply.
type message struct {
	Type     messageType `json:"type"`
	RoomCode string      `json:"room_code,omitempty"`
	PeerAddr string      `json:"peer_addr,omitempty"`
}
