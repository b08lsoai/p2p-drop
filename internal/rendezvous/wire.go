package rendezvous

const maxMessageSize = 1200

type messageType string

const (
	create   messageType = "CREATE"    // Receiver asks the server to create a room.
	created  messageType = "CREATED"   // Server returns the room code.
	join     messageType = "JOIN"      // Sender joins a room by code.
	peer     messageType = "PEER"      // Server tells a client where to reach the other client.
	failed   messageType = "ERROR"     // Server rejects JOIN and names the reason.
	punch    messageType = "PUNCH"     // Client probes the direct UDP path to the peer.
	punchAck messageType = "PUNCH_ACK" // Peer confirms receipt of the probe.
)

// Reasons carried by ERROR.
const (
	roomNotFound = "ROOM_NOT_FOUND"
	roomBusy     = "ROOM_BUSY"
)

// Each datagram contains one JSON object. CREATE carries session, a random ID
// that tells a retry from a new run of the receiver on the same address.
// CREATED and JOIN carry room_code. ERROR carries room_code and reason. PEER carries both room_code and
// peer_addr, the other client's IP:port as observed by the server.
// After JOIN, the receiver's next CREATE also gets a PEER reply.
//
// PUNCH and PUNCH_ACK carry room_code, session, a random ID of the client that
// sent them, and mac, computed with the secret from the invitation. PUNCH_ACK
// repeats the session it answers in reply_to. Clients exchange them
// directly using the same UDP sockets they use for room signaling.
type message struct {
	Type     messageType `json:"type"`
	Session  string      `json:"session,omitempty"`
	RoomCode string      `json:"room_code,omitempty"`
	PeerAddr string      `json:"peer_addr,omitempty"`
	Reason   string      `json:"reason,omitempty"`

	// CREATE and JOIN list the client's private addresses. PEER passes them on
	// only if the server sees both clients behind the same external IP.
	LocalAddrs []string `json:"local_addrs,omitempty"`

	ReplyTo string `json:"reply_to,omitempty"`
	MAC     []byte `json:"mac,omitempty"`
}
