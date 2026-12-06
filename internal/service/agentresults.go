package service

import (
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
)

// maximumPendingResults bounds the unitResults one connection may hold without their finished: the
// agent sends each just before its finished (B123), so a few are pending at a time.
const maximumPendingResults = 256

// resultsKey names one assignment's unitResults on one connection of an agent.
type resultsKey struct {
	agent      uuid.UUID
	generation int64
	assignment uuid.UUID
	fence      int64
}

// pendingResult is a unitResults frame waiting for its finished: its reference and its payload,
// which the assignment's decision reads (B123).
type pendingResult struct {
	reference protocol.ResultsReference
	payload   json.RawMessage
}

// resultsArrived keeps a unitResults frame until its finished (B123); a connection with too many
// pending is broken.
func (d *AgentDispatch) resultsArrived(key uuid.UUID, generation int64, results protocol.UnitResults) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	pending := 0
	for held := range d.pendingResults {
		if held.agent == key && held.generation == generation {
			pending++
		}
	}
	entry := resultsKey{agent: key, generation: generation, assignment: results.Assignment, fence: results.Fence}
	if _, again := d.pendingResults[entry]; !again && pending >= maximumPendingResults {
		return fmt.Errorf("%w: more than %d unitResults without their finished", protocol.ErrMalformed, maximumPendingResults)
	}
	d.pendingResults[entry] = pendingResult{reference: protocol.ReferenceOf(results.Results), payload: results.Results}
	return nil
}

// resultsMatch takes a finished's unitResults (B123) and answers their payload: a finished that
// names results needs the unitResults frame of its assignment with that length and SHA-256 before
// it, one that names none must have none; anything else breaks the protocol, and the connection
// closes with 1007 (the agent sends both again after its reconnect).
func (d *AgentDispatch) resultsMatch(key uuid.UUID, generation int64, finished protocol.Finished) (json.RawMessage, error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	entry := resultsKey{agent: key, generation: generation, assignment: finished.Assignment, fence: finished.Fence}
	got, arrived := d.pendingResults[entry]
	delete(d.pendingResults, entry)
	switch {
	case finished.UnitResults == nil && !arrived:
		// a build or unit that never exited sends none (B123); the leader cannot tell a missing one yet (TODO.md)
		return nil, nil
	case finished.UnitResults == nil:
		return nil, fmt.Errorf("%w: unitResults for %s without a finished that names them", protocol.ErrMalformed, finished.Assignment)
	case !arrived:
		return nil, fmt.Errorf("%w: a finished of %s without its unitResults", protocol.ErrMalformed, finished.Assignment)
	case got.reference != *finished.UnitResults:
		return nil, fmt.Errorf("%w: the unitResults of %s do not match its finished", protocol.ErrMalformed, finished.Assignment)
	}
	return got.payload, nil
}

// dropResults forgets the pending unitResults of an agent's connection that ended; the caller holds
// the mutex.
func (d *AgentDispatch) dropResults(key uuid.UUID, generation int64) {
	for held := range d.pendingResults {
		if held.agent == key && held.generation == generation {
			delete(d.pendingResults, held)
		}
	}
}
