package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A failure of the database or of the way to it may succeed when tried again; an answer that
// refuses the statement, or a run that is gone, fails the same way every time.
func TestTransientFailureTellsTheDatabaseFromTheStatement(t *testing.T) {
	for name, test := range map[string]struct {
		err       error
		transient bool
	}{
		"a dropped connection":     {&net.OpError{Op: "read", Net: "tcp", Err: errors.New("reset")}, true},
		"a deadline":               {fmt.Errorf("read the run: %w", context.DeadlineExceeded), true},
		"an end of the stream":     {io.ErrUnexpectedEOF, true},
		"a refused connection":     {&pgconn.PgError{Code: "08006"}, true},
		"a serialisation rollback": {&pgconn.PgError{Code: "40001"}, true},
		"a shutdown":               {&pgconn.PgError{Code: "57P01"}, true},
		"a lock not available":     {&pgconn.PgError{Code: "55P03"}, true},
		"an undefined column":      {fmt.Errorf("read the run: %w", &pgconn.PgError{Code: "42703"}), false},
		"a violated check":         {&pgconn.PgError{Code: "23514"}, false},
		"a run that is gone":       {model.ErrNotFound, false},
		"a cancel":                 {context.Canceled, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, test.transient, transientFailure(test.err))
		})
	}
}
