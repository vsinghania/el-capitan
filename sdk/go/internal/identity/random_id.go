// Package identity supplies opaque random IDs at the infrastructure boundary.
package identity

import "crypto/rand"

func NewID() string {
	return rand.Text()
}
