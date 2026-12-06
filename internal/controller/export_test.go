package controller

// OnKeyRead makes the controller call heard once a dial's key was read and found active, before
// its hello is read.
func (c *AgentSocketController) OnKeyRead(heard func()) { c.keyRead.Store(&heard) }
