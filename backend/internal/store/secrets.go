package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// sealer encrypts small values with AES-256-GCM.
type sealer struct{ aead cipher.AEAD }

func newSealer(key [32]byte) (sealer, error) {
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return sealer{}, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	return sealer{aead}, err
}

// seal ties the result to owner, so it can't be moved to another row.
func (s sealer) seal(plain []byte, owner string) []byte {
	return s.aead.Seal(nil, nil, plain, []byte(owner))
}

func (s sealer) open(sealed []byte, owner string) ([]byte, error) {
	return s.aead.Open(nil, nil, sealed, []byte(owner))
}

// loadKey derives the key from secret, or reads it from file, creating the file
// on first use.
func loadKey(secret, file string) ([32]byte, error) {
	var key [32]byte
	if secret != "" {
		return sha256.Sum256([]byte(secret)), nil
	}

	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		_, _ = rand.Read(key[:]) // never fails
		_, err = f.Write(key[:])
		return key, errors.Join(err, f.Close())
	}
	if !errors.Is(err, fs.ErrExist) {
		return key, err
	}
	b, err := os.ReadFile(file)
	if err != nil {
		return key, err
	}
	if len(b) != len(key) {
		return key, fmt.Errorf("%s is damaged: expected %d bytes, found %d", file, len(key), len(b))
	}
	return [32]byte(b), nil
}
