package encryption

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/vsinghania/el-capitan/internal/provisioning"
)

var storedUser = provisioning.BrokerUser{TenantID: "left", Username: "wfe-tenant-left.1", Password: "hidden-password"}

func newTestCipher(t *testing.T, fill byte) provisioning.IPasswordCipher {
	t.Helper()
	passwords, err := NewPasswordCipher([KeySize]byte(bytes.Repeat([]byte{fill}, KeySize)))
	if err != nil {
		t.Fatal(err)
	}
	return passwords
}

func TestPasswordRoundTripHidesThePlaintext(t *testing.T) {
	passwords := newTestCipher(t, 1)
	first, err := passwords.Encrypt(storedUser)
	if err != nil {
		t.Fatal(err)
	}
	second, err := passwords.Encrypt(storedUser)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(first, []byte(storedUser.Password)) || bytes.Equal(first, second) {
		t.Fatal("ciphertext reveals or repeats the password")
	}
	for _, ciphertext := range [][]byte{first, second} {
		if password, err := passwords.Decrypt(storedUser.TenantID, storedUser.Username, ciphertext); err != nil || password != storedUser.Password {
			t.Fatalf("round trip failed: %v", err)
		}
	}
}

func TestPasswordIsBoundToItsKeyTenantAndUser(t *testing.T) {
	passwords := newTestCipher(t, 1)
	ciphertext, err := passwords.Encrypt(storedUser)
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(ciphertext)
	changed[len(changed)-1] ^= 1
	unknownFormat := bytes.Clone(ciphertext)
	unknownFormat[0]++
	for name, attempt := range map[string]func() (string, error){
		"another key":    func() (string, error) { return newTestCipher(t, 2).Decrypt("left", storedUser.Username, ciphertext) },
		"another tenant": func() (string, error) { return passwords.Decrypt("right", storedUser.Username, ciphertext) },
		"another user":   func() (string, error) { return passwords.Decrypt("left", "wfe-tenant-left.2", ciphertext) },
		"changed":        func() (string, error) { return passwords.Decrypt("left", storedUser.Username, changed) },
		"unknown format": func() (string, error) { return passwords.Decrypt("left", storedUser.Username, unknownFormat) },
		"truncated":      func() (string, error) { return passwords.Decrypt("left", storedUser.Username, ciphertext[:5]) },
		"empty":          func() (string, error) { return passwords.Decrypt("left", storedUser.Username, nil) },
	} {
		password, err := attempt()
		if !errors.Is(err, provisioning.ErrCredentialsUnreadable) || password != "" || strings.Contains(err.Error(), storedUser.Password) {
			t.Errorf("%s: unexpected result: %v", name, err)
		}
	}
}

func TestPasswordCipherRequiresAKeyAndACompleteUser(t *testing.T) {
	if _, err := NewPasswordCipher([KeySize]byte{}); err == nil {
		t.Error("an unset key was accepted")
	}
	for _, user := range []provisioning.BrokerUser{
		{Username: storedUser.Username, Password: storedUser.Password},
		{TenantID: storedUser.TenantID, Password: storedUser.Password},
		{TenantID: storedUser.TenantID, Username: storedUser.Username},
	} {
		if _, err := newTestCipher(t, 1).Encrypt(user); err == nil {
			t.Error("an incomplete user was accepted")
		}
	}
}
