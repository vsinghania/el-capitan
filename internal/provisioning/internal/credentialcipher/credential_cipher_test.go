package credentialcipher_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/vsinghania/el-capitan/internal/provisioning"
	"github.com/vsinghania/el-capitan/internal/provisioning/internal/credentialcipher"
)

func TestSealedPasswordIsBoundToItsTenantAndKey(t *testing.T) {
	original, err := credentialcipher.New(bytes.Repeat([]byte{1}, credentialcipher.KeyBytes))
	if err != nil {
		t.Fatal(err)
	}
	replaced, err := credentialcipher.New(bytes.Repeat([]byte{2}, credentialcipher.KeyBytes))
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := original.Seal("tenant-a", "password")
	if err != nil || bytes.Contains(sealed, []byte("password")) {
		t.Fatalf("password was not encrypted: %v", err)
	}
	again, err := original.Seal("tenant-a", "password")
	if err != nil || bytes.Equal(sealed, again) {
		t.Fatalf("ciphertexts repeat: %v", err)
	}
	if password, err := original.Open("tenant-a", sealed); err != nil || password != "password" {
		t.Fatalf("password did not survive: %v", err)
	}

	tampered := bytes.Clone(sealed)
	tampered[len(tampered)-1] ^= 1
	for name, open := range map[string]func() (string, error){
		"another tenant": func() (string, error) { return original.Open("tenant-b", sealed) },
		"another key":    func() (string, error) { return replaced.Open("tenant-a", sealed) },
		"tampered":       func() (string, error) { return original.Open("tenant-a", tampered) },
		"truncated":      func() (string, error) { return original.Open("tenant-a", sealed[:4]) },
	} {
		if password, err := open(); password != "" || !errors.Is(err, provisioning.ErrUnreadableCredential) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCipherRequiresAFullKey(t *testing.T) {
	if _, err := credentialcipher.New(make([]byte, 16)); err == nil {
		t.Fatal("short key was accepted")
	}
}
