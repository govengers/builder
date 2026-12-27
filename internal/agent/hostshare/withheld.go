package hostshare

import "strings"

// withheld is a failure whose text does not name secret, a fetch's relay token: its text goes to
// the agent's log. errors.Is and errors.As see the failure itself.
type withheld struct {
	error
	secret string
}

func (w withheld) Error() string { return strings.ReplaceAll(w.error.Error(), w.secret, "[withheld]") }

func (w withheld) Unwrap() error { return w.error }

// without answers err with secret taken out of its text; "" is no secret.
func without(err error, secret string) error {
	if err == nil || secret == "" {
		return err
	}
	return withheld{err, secret}
}
