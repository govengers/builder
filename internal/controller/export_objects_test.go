package controller

import "time"

// ShortenRequestDuration bounds the reading of an upload-pack request by within.
func (c *AgentObjectsController) ShortenRequestDuration(within time.Duration) {
	c.requestDuration = within
}
