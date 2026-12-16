package locks

import (
	"crypto/rand"
	"encoding/hex"
)

// uuid returns a random 16-byte hex token — the lock ownership token (R5).
func uuid() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand never fails in practice
	}
	return hex.EncodeToString(b)
}