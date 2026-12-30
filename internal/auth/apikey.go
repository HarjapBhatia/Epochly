// Package auth makes and checks API keys. A key is shown once; only its hash is stored.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"
	"time"
)

const (
	start     = "epk_live_"
	prefixLen = len(start) + 8 // enough to find the row; the other 35 characters stay unknown
	keyLen    = len(start) + 43
)

// Key is what may be shown of a key after it was created.
type Key struct {
	ID        string     `json:"id"`
	Prefix    string     `json:"prefix"`
	CreatedAt time.Time  `json:"created_at"`
	RevokedAt *time.Time `json:"revoked_at"` // null while the key works
}

// NewKey returns a random key with 256 bits.
func NewKey() string {
	b := make([]byte, 32)
	rand.Read(b) // never fails
	return start + fmt.Sprintf("%043s", new(big.Int).SetBytes(b).Text(62))
}

// Prefix returns the part of a key that is stored readable, to find its row. ok is false if this can't be a key.
func Prefix(key string) (prefix string, ok bool) {
	if len(key) != keyLen || !strings.HasPrefix(key, start) {
		return "", false
	}
	return key[:prefixLen], true
}

// Hash needs no salt and no slow algorithm: nobody can guess 256 random bits.
func Hash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Matches takes the same time for every wrong key; a normal == would leak how much of the hash was right.
func Matches(key, hash string) bool {
	return subtle.ConstantTimeCompare([]byte(Hash(key)), []byte(hash)) == 1
}
