package kv

import (
	"crypto/sha256"
	"encoding/hex"
)

// KeyDigest renders a key the way it may appear in logs and error text: the
// first four bytes of its SHA-256 digest as eight lowercase hex characters.
// cart:1001 hashes to 5bce529e. Values never appear in logs or error text.
func KeyDigest(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:4])
}
