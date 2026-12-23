package model_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestAPersonsIdIsItsIssuersAndSubjects(t *testing.T) {
	t.Parallel()
	person := model.Person{Issuer: "https://issuer.example.com/a", Subject: "bc"}
	require.Equal(t, person.ID(), model.Person{Issuer: person.Issuer, Subject: person.Subject, Username: "new name", Role: model.RoleAdmin}.ID())
	require.NotEqual(t, person.ID(), model.Person{Issuer: "https://issuer.example.com/ab", Subject: "c"}.ID(), "the parts do not run into each other")
	require.True(t, model.APIKey{ID: person.ID()}.SingleSignOn())
	require.False(t, model.APIKey{ID: uuid.Must(uuid.NewV7())}.SingleSignOn())
}

func TestAPersonsNameIsOneTheDatabaseStores(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name   string
		person model.Person
		want   string
	}{
		{name: "the user name", person: model.Person{Username: "alex", Email: "alex@example.com", Subject: "1"}, want: "alex"},
		{name: "else the address", person: model.Person{Email: "alex@example.com", Subject: "1"}, want: "alex@example.com"},
		{name: "else the subject", person: model.Person{Username: "\x00", Subject: "1"}, want: "1"},
		{name: "cut to 100 characters", person: model.Person{Username: strings.Repeat("ä", 101)}, want: strings.Repeat("ä", 100)},
		{name: "nothing storable at all", person: model.Person{Subject: "\x00"}, want: "unnamed"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, testCase.want, testCase.person.DisplayName())
		})
	}
}

func TestNoClientChoosesAPersonsId(t *testing.T) {
	t.Parallel()
	id := model.Person{Issuer: "https://issuer.example.com", Subject: "1"}.ID()
	err := model.NewAPIKey{ID: &id, Name: "key", Role: model.RoleMember}.Validate()
	require.ErrorIs(t, err, model.ErrInvalid)
}
