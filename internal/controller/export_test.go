package controller

// OnKeyRead makes the controller call heard once a dial's key was read and found active, before
// its hello is read.
// A nil heard clears it.
func (c *AgentSocketController) OnKeyRead(heard func()) {
	if heard == nil {
		c.keyRead.Store(nil)
		return
	}
	c.keyRead.Store(&heard)
}
