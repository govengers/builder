package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// unitsTable is the units' table, whose changes carry their run as partition.
const unitsTable = "run_units"

// unitsChanged brings the log of the run whose units changed up to the record (B128).
func (d *Dispatcher) unitsChanged(partition string) {
	run, err := uuid.Parse(partition)
	if err != nil || d.unitLogs == nil {
		return
	}
	d.submitUnitLog(run)
}

// writeUnitLog asks for a units run's log once it runs or ended.
func (d *Dispatcher) writeUnitLog(run model.Run) {
	if d.unitLogs != nil && run.IsUnits() && (run.State == model.RunStateRunning || run.State.Ended()) {
		d.submitUnitLog(run.ID)
	}
}

// relistUnitLogs has the owed logs listed now: after a resynchronisation, which a resume brings
// with it, since a signal may have been missed. Run lists them as it begins to serve.
func (d *Dispatcher) relistUnitLogs() {
	if serving, served := d.servingUnitLogs(); served {
		d.unitLogs.Relist(serving, d.goOwned)
	}
}

// servingUnitLogs is the context the logs of units runs are written under, and whether they are:
// a server that writes them and serves.
func (d *Dispatcher) servingUnitLogs() (context.Context, bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.serving, d.unitLogs != nil && d.serving != context.Background()
}

func (d *Dispatcher) submitUnitLog(run uuid.UUID) {
	// before Run serves, nothing: it lists the owed logs as it begins
	if serving, served := d.servingUnitLogs(); served {
		d.unitLogs.Submit(serving, run, d.goOwned)
	}
}
