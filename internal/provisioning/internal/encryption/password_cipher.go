// Package encryption protects stored broker passwords with authenticated
// encryption.
package encryption

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/tenant"
)

// KeySize selects AES-256.
const KeySize = 32

// formatVersion is the first byte of every ciphertext. A new format also changes
// the binding.
const formatVersion = 1

type passwordCipher struct {
	aead cipher.AEAD
}

func NewPasswordCipher(key [KeySize]byte) (provisioning.IPasswordCipher, error) {
	if key == [KeySize]byte{} {
		return nil, errors.New("broker password encryption requires a key")
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &passwordCipher{aead: aead}, nil
}

func (passwords *passwordCipher) Encrypt(user provisioning.BrokerUser) ([]byte, error) {
	if !user.TenantID.Valid() || user.Username == "" || user.Password == "" {
		return nil, errors.New("broker password encryption requires a complete user")
	}
	return passwords.aead.Seal([]byte{formatVersion}, nil, []byte(user.Password), binding(user.TenantID, user.Username)), nil
}

func (passwords *passwordCipher) Decrypt(owner tenant.TenantID, username string, ciphertext []byte) (string, error) {
	if len(ciphertext) == 0 || ciphertext[0] != formatVersion {
		return "", fmt.Errorf("%w: unknown format", provisioning.ErrCredentialsUnreadable)
	}
	password, err := passwords.aead.Open(nil, nil, ciphertext[1:], binding(owner, username))
	if err != nil {
		return "", fmt.Errorf("%w: %w", provisioning.ErrCredentialsUnreadable, err)
	}
	return string(password), nil
}

// binding ties a ciphertext to one broker user, so it cannot be moved to another
// tenant or outlive a rotation. A valid tenant ID contains no NUL.
func binding(owner tenant.TenantID, username string) []byte {
	return []byte("el-capitan broker password v1\x00" + string(owner) + "\x00" + username)
}
