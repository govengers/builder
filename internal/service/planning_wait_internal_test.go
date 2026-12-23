package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// failsAtTheReturn is a leadership whose return comes with a resume's failed planning of run.
type failsAtTheReturn struct {
	Leadership
	intake *IntakeService
	run    uuid.UUID
	at     time.Time
}

func (l *failsAtTheReturn) Await(context.Context) error {
	if l.at.IsZero() {
		l.at = time.Now()
		l.intake.mutex.Lock()
		defer l.intake.mutex.Unlock()
		l.intake.planning[l.run] = planningTries{notBefore: l.at.Add(200 * time.Millisecond)}
	}
	return nil
}

func (l *failsAtTheReturn) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// Codex delta 2, probe 7: a planning that waited for the leader's return looks at its earliest
// time again, which the resume may have set anew (B143).
func TestAPlanningKeepsTheTimeAResumeSet(t *testing.T) {
	t.Parallel()
	run := model.Run{ID: uuid.New()}
	intake := &IntakeService{now: time.Now, planning: map[uuid.UUID]planningTries{}}
	leader := &failsAtTheReturn{intake: intake, run: run.ID}
	dispatcher := &Dispatcher{intake: intake, leader: leader}

	_, release, err := dispatcher.awaitPlanning(t.Context(), run.ID)
	require.NoError(t, err)
	release()

	require.GreaterOrEqual(t, time.Since(leader.at), 200*time.Millisecond)
}
