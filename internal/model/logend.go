package model

import "github.com/google/uuid"

// LogEnd is how the record has one log: its latest generation, whether that one is over, and its
// recorded length, nil where none is (design B89).
type LogEnd struct {
	ID         uuid.UUID
	Generation int64
	Over       bool
	Length     *int64
}
