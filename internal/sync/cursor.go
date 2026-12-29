package sync

import (
	"encoding/base64"
	"encoding/json"
	"strings"
)

// cursorPayload is the opaque cursor wire payload: an epoch plus the last
// journal sequence the client has applied for that channel. Clients treat the
// encoded string as opaque and persist/return it verbatim.
type cursorPayload struct {
	Epoch string `json:"e"`
	Seq   int64  `json:"s"`
}

func encodeCursor(epoch string, seq int64) string {
	raw, err := json.Marshal(cursorPayload{Epoch: epoch, Seq: seq})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(cursor string) (epoch string, seq int64, ok bool) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return "", 0, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return "", 0, false
	}
	var p cursorPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return "", 0, false
	}
	if p.Epoch == "" || p.Seq < 0 {
		return "", 0, false
	}
	return p.Epoch, p.Seq, true
}
