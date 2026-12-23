package execute

import (
	"encoding/json"
	"time"
)

// Stages are the durations of an execution's stages the agent measured (B99), nil for a stage
// the execution did not reach. Fetch is the agent's adapter's, never the executor's: the run's
// objects copied into the agent's store before Execute (B80, B92). Claim is the cold sandbox
// prepared and started, with image (the image's id looked up, a containerd inspect), network, checkout, container (created and
// started) and events (the sandbox registered for its die and oom events) inside it; handoff is
// the claim's end to the runner's acknowledgement of exec (`started.at`, B87), command the
// command's run to `exited.at`, collect `exited`'s arrival to the verdict decided (B88).
type Stages struct {
	Fetch                                              *time.Duration
	Claim, Image, Network, Checkout, Container, Events *time.Duration
	Handoff, Command, Collect                          *time.Duration
	// A build's own: List and Compile inside Command as its job measured them, Keep and
	// Upload after it, its outputs copied and hashed and its binaries given to the server.
	List, Compile, Keep, Upload *time.Duration
}

// stagesJSON is `finished.stages` (B86, B99): a flat object of milliseconds by stage name in
// B99's order, claim's inner stages beside it, a stage not reached left out.
type stagesJSON struct {
	Fetch     *int64 `json:"fetch,omitempty"`
	Claim     *int64 `json:"claim,omitempty"`
	Image     *int64 `json:"image,omitempty"`
	Network   *int64 `json:"network,omitempty"`
	Checkout  *int64 `json:"checkout,omitempty"`
	Container *int64 `json:"container,omitempty"`
	Events    *int64 `json:"events,omitempty"`
	Handoff   *int64 `json:"handoff,omitempty"`
	Command   *int64 `json:"command,omitempty"`
	Collect   *int64 `json:"collect,omitempty"`
	List      *int64 `json:"list,omitempty"`
	Compile   *int64 `json:"compile,omitempty"`
	Keep      *int64 `json:"keep,omitempty"`
	Upload    *int64 `json:"upload,omitempty"`
}

// JSON is the stages as `finished` carries them.
func (s Stages) JSON() json.RawMessage {
	data, _ := json.Marshal(stagesJSON{ //nolint:errchkjson // a struct of integer pointers always encodes
		Fetch: milliseconds(s.Fetch), Claim: milliseconds(s.Claim), Image: milliseconds(s.Image), Network: milliseconds(s.Network),
		Checkout: milliseconds(s.Checkout), Container: milliseconds(s.Container), Events: milliseconds(s.Events),
		Handoff: milliseconds(s.Handoff), Command: milliseconds(s.Command), Collect: milliseconds(s.Collect),
		List: milliseconds(s.List), Compile: milliseconds(s.Compile),
		Keep: milliseconds(s.Keep), Upload: milliseconds(s.Upload),
	})
	return data
}

func milliseconds(duration *time.Duration) *int64 {
	if duration == nil {
		return nil
	}
	value := max(duration.Milliseconds(), 0) // a clock that stepped back reads 0, never negative
	return &value
}

// timed measures one stage from began to now.
func timed(began time.Time) *time.Duration {
	elapsed := time.Since(began)
	return &elapsed
}

// between is the duration from one boundary to another, nil when either was not reached.
func between(start, end time.Time) *time.Duration {
	if start.IsZero() || end.IsZero() {
		return nil
	}
	elapsed := end.Sub(start)
	return &elapsed
}
