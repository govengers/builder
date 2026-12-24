package replica

import (
	"context"
	"errors"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// The standby's disk floor (B166). Under it a standby copies no log and no file between agents,
// gives up those it has as far as it must, never a repository, and counts as not complete. It
// starts again only once the floor, some room to spare and everything it lacks for room fit, so
// what it copies back does not put it under the floor again.

const (
	// keptLogAge is how long ago a log was written here before it may be given up for room.
	keptLogAge = 7 * 24 * time.Hour
	// spareShare is the part of the floor a standby wants free above it before it starts again.
	spareShare = 10
)

// Room reserves room on the data volume and leaves floor bytes of it free besides:
// model.ErrNoRoom when it cannot. The answer releases it. *service.RoomLedger satisfies it.
type Room interface {
	ReserveAbove(size, floor int64) (func(), error)
}

var errRoomAgain = errors.New("replica: there is room again")

// Short says whether the standby is under its disk floor.
func (f *Follower) Short() bool { return f.short.Load() }

// reserve takes the room for one file of the leader's; false when there is none, which the
// follower keeps as one it lacks.
func (f *Follower) reserve(name string, size int64) (release func(), fits bool, err error) {
	if f.options.Room == nil {
		return func() {}, true, nil
	}
	f.room.Lock()
	defer f.room.Unlock()
	if !f.short.Load() {
		taken, err := f.options.Room.ReserveAbove(size, f.options.Floor)
		if err == nil {
			f.reserving++
			return func() {
				taken()
				f.room.Lock()
				defer f.room.Unlock()
				f.reserving--
			}, true, nil
		}
		if !errors.Is(err, model.ErrNoRoom) {
			return nil, false, err
		}
		f.runShort(err)
	}
	f.lacked[name] = size
	return nil, false, nil
}

// runShort marks the follower short of room; its caller holds room.
func (f *Follower) runShort(cause error) {
	f.short.Store(true)
	we := wideevent.Begin(f.options.Emitter, "replica.short_of_room")
	we.Int64("replica.floor_bytes", f.options.Floor)
	we.Failure(cause)
	we.Emit()
}

// forget drops a file from those lacked for room: the leader has it no more.
func (f *Follower) forget(name string) {
	f.room.Lock()
	defer f.room.Unlock()
	delete(f.lacked, name)
}

// forgetUnnamed drops those lacked that the leader's list did not name.
func (f *Follower) forgetUnnamed(named map[string]bool) {
	f.room.Lock()
	defer f.room.Unlock()
	for name := range f.lacked {
		if !named[name] {
			delete(f.lacked, name)
		}
	}
}

// under says whether less than floor bytes of the volume are free; its caller holds room.
func (f *Follower) under(floor int64) (bool, error) {
	release, err := f.options.Room.ReserveAbove(0, floor)
	if errors.Is(err, model.ErrNoRoom) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	release()
	return false, nil
}

// keepRoom looks at the floor until the connection ends: it finds the volume filled by others,
// gives up copies while short, and ends the connection once there is room again, so the next one
// copies what is missing.
func (s *session) keepRoom(ctx context.Context, end context.CancelCauseFunc) {
	if s.follower.options.Room == nil {
		return
	}
	ticker := time.NewTicker(s.follower.options.Poll)
	defer ticker.Stop()
	for {
		again, err := s.lookAtRoom(ctx)
		if again {
			// first: this session never marks again, so no word of it follows the end of short
			end(errRoomAgain)
			s.roomAgain()
			return
		}
		if err != nil && ctx.Err() == nil && !errors.Is(err, errLeaderIncomplete) {
			we := wideevent.Begin(s.follower.options.Emitter, "replica.room")
			we.Failure(err)
			we.Emit()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// roomAgain ends the follower's being short, after the session that was short.
func (s *session) roomAgain() {
	follower := s.follower
	follower.room.Lock()
	var lacked int64
	for _, size := range follower.lacked {
		lacked += size
	}
	follower.short.Store(false)
	clear(follower.lacked)
	follower.room.Unlock()
	we := wideevent.Begin(follower.options.Emitter, "replica.room_again")
	we.Int64("replica.bytes_lacked", lacked)
	we.Emit()
}

// lookAtRoom is one look; again when a follower that was short has room for all it lacks.
func (s *session) lookAtRoom(ctx context.Context) (again bool, err error) {
	follower := s.follower
	follower.room.Lock()
	defer follower.room.Unlock()
	if !follower.short.Load() {
		// A reservation of its own is in the free space too, partly: the next look sees.
		if follower.reserving > 0 {
			return false, nil
		}
		under, err := follower.under(follower.options.Floor)
		if under {
			follower.runShort(model.ErrNoRoom)
		}
		return false, err
	}
	var lacked int64
	for _, size := range follower.lacked {
		lacked += size
	}
	release, err := follower.options.Room.ReserveAbove(lacked, follower.options.Floor+follower.options.Floor/spareShare)
	if err == nil {
		release()
		return true, nil
	}
	if !errors.Is(err, model.ErrNoRoom) {
		return false, err
	}
	return false, s.giveUp(ctx)
}

// giveUp removes copies while the volume is under the floor: the files between agents first, then,
// if that was not enough, the logs written here keptLogAge ago; never a repository. It is a
// removal like any other, so only on the word of a leader whose own copies are complete: else
// these may be the only ones. Its caller holds room.
func (s *session) giveUp(ctx context.Context) error {
	follower := s.follower
	if under, err := follower.under(follower.options.Floor); !under || err != nil {
		return err
	}
	local, err := follower.options.Files.List()
	if err != nil {
		return err
	}
	var blobs, logs []File
	for _, file := range local {
		switch {
		case !isLog(file.Path):
			blobs = append(blobs, file)
		case time.Since(file.Modified) >= keptLogAge:
			logs = append(logs, file)
		}
	}
	if len(blobs)+len(logs) == 0 {
		return nil
	}
	if err := s.confirm(ctx); err != nil {
		return err
	}
	if err := follower.options.Files.ForgetCopiedUntil(); err != nil {
		return err
	}
	var given givenUp
	defer func() {
		we := wideevent.Begin(follower.options.Emitter, "replica.gave_up_for_room")
		we.Int64("replica.files", given.files).Int64("replica.bytes", given.bytes)
		we.Emit()
	}()
	for _, group := range [][]File{blobs, logs} {
		if under, err := follower.under(follower.options.Floor); !under || err != nil {
			return err
		}
		if err := s.giveUpHeld(ctx, group, &given); err != nil {
			return err
		}
	}
	return nil
}

// givenUp counts the copies given up for want of room.
type givenUp struct{ files, bytes int64 }

// giveUpHeld removes those of the files the leader has just said it has: any other may be the only
// one of its kind.
func (s *session) giveUpHeld(ctx context.Context, group []File, given *givenUp) error {
	follower := s.follower
	for _, file := range group {
		held, err := s.leaderHolds(ctx, file.Path)
		if err != nil {
			return err
		}
		if !held {
			continue
		}
		if err := follower.options.Files.Remove(file.Path); err != nil {
			return err
		}
		follower.lacked[file.Path] = file.Size
		given.files, given.bytes = given.files+1, given.bytes+file.Size
	}
	return nil
}

// leaderHolds asks right now whether a leader with complete copies has this very file, in one
// answer that says both.
func (s *session) leaderHolds(ctx context.Context, name string) (bool, error) {
	here, err := s.follower.options.Files.Hash(name)
	if err != nil {
		return false, err
	}
	there, err := s.leadersHash(ctx, name, len(here), VouchedHashQuery)
	if errors.Is(err, errNotThere) || errors.Is(err, errNotVouched) {
		return false, nil
	}
	return there == here, err
}
