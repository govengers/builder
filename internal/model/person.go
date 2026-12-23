package model

import (
	"cmp"
	"strings"

	"github.com/google/uuid"
)

// personKeyVersion is the UUID version of a person's row: derived from who the identity provider
// says the person is, never chosen and never one the database picks (design B159).
const personKeyVersion = 5

// personNamespace is the namespace of the ids of people.
var personNamespace = uuid.MustParse("7d0f5c2e-9a4b-4e63-8b0a-3c1f6a2d9e17")

// Person is who the identity provider signed in (single sign-on, design B159).
type Person struct {
	// Issuer and Subject name the person for good; neither holds a NUL.
	Issuer, Subject string
	Username, Email string
	Role            Role
}

// ID is the id of the person's row: the same at every sign-in.
func (p Person) ID() uuid.UUID {
	return uuid.NewSHA1(personNamespace, []byte(p.Issuer+"\x00"+p.Subject))
}

// DisplayName is the name of the person's row: the user name, else the address, else the subject,
// as the database can store it.
func (p Person) DisplayName() string {
	name := []rune(cmp.Or(storable(p.Username), storable(p.Email), storable(p.Subject), "unnamed"))
	return string(name[:min(len(name), maximumKeyNameLength)])
}

// storable is value without what the database refuses.
func storable(value string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(value, ""), "\x00", "")
}

// SingleSignOn says whether the key is the row of a person, who signs in at the identity
// provider and holds no API key.
func (k APIKey) SingleSignOn() bool { return k.ID.Version() == personKeyVersion }
