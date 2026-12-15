package rendezvous

import (
	"encoding/base32"
	"errors"
	"strings"

	"p2p-drop/internal/secure"
)

// Invite is what the receiver gives to the sender: ROOMCODE-SECRET. Only the
// room code goes to the server.
type Invite struct {
	RoomCode string
	Secret   secure.Secret
}

var secretEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

func (i Invite) String() string {
	return i.RoomCode + "-" + secretEncoding.EncodeToString(i.Secret[:])
}

// ParseInvite accepts any letter case and surrounding spaces.
func ParseInvite(s string) (Invite, error) {
	room, encoded, found := strings.Cut(strings.ToUpper(strings.TrimSpace(s)), "-")
	secret, err := secretEncoding.DecodeString(encoded)
	if !found || !validRoomCode(room) || err != nil || len(secret) != len(secure.Secret{}) {
		return Invite{}, errors.New("invalid code: copy the whole code printed by the receiver")
	}
	return Invite{RoomCode: room, Secret: secure.Secret(secret)}, nil
}

// validRoomCode checks for the Base32 alphabet.
func validRoomCode(code string) bool {
	if code == "" || len(code) > 16 {
		return false
	}
	for _, c := range code {
		if (c < 'A' || c > 'Z') && (c < '2' || c > '7') {
			return false
		}
	}
	return true
}
