// Package credentialcipher encrypts pending broker passwords with AES-256-GCM.
package credentialcipher

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

const KeyBytes = 32

type credentialCipher struct{ sealer cipher.AEAD }

func New(key []byte) (provisioning.ICredentialCipher, error) {
	if len(key) != KeyBytes {
		return nil, errors.New("credential cipher requires a 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	sealer, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &credentialCipher{sealer: sealer}, nil
}

// Seal prepends a random nonce to the ciphertext.
func (credentials *credentialCipher) Seal(owner tenant.TenantID, password string) ([]byte, error) {
	nonce := make([]byte, credentials.sealer.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return credentials.sealer.Seal(nonce, nonce, []byte(password), []byte(owner)), nil
}

func (credentials *credentialCipher) Open(owner tenant.TenantID, sealed []byte) (string, error) {
	size := credentials.sealer.NonceSize()
	if len(sealed) < size {
		return "", provisioning.ErrUnreadableCredential
	}
	password, err := credentials.sealer.Open(nil, sealed[:size], sealed[size:], []byte(owner))
	if err != nil {
		return "", provisioning.ErrUnreadableCredential
	}
	return string(password), nil
}
