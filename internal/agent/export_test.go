package agent

// SlowSender makes host call sending before it writes each frame, as a slow connection would.
func SlowSender(host *Host, sending func()) { host.sending = sending }
