package units

import (
	"context"
	"slices"
	"sync"
)

// Layouts keeps the layouts of the trees read last, at most size of them, by the tree's id: the
// units of a tree planned again, or of several runs of one tree, read its listing once. A layout
// is safe for several plans at once.
type Layouts struct {
	mutex  sync.Mutex
	size   int
	order  []string // the trees' ids, the most recent last
	byTree map[string]*Layout
}

// NewLayouts answers a cache of at most size layouts (1 when size is smaller).
func NewLayouts(size int) *Layouts {
	return &Layouts{size: max(1, size), byTree: map[string]*Layout{}}
}

// Read answers the tree's layout, from the cache when it holds the tree's id. Two reads of one
// tree at once may both list it; the later one is kept.
func (c *Layouts) Read(ctx context.Context, tree Tree) (*Layout, error) {
	id := tree.Root()
	c.mutex.Lock()
	if layout, held := c.byTree[id]; held {
		c.touch(id)
		c.mutex.Unlock()
		return layout, nil
	}
	c.mutex.Unlock()
	layout, err := Read(ctx, tree)
	if err != nil {
		return nil, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.byTree[id] = layout
	c.touch(id)
	for len(c.order) > c.size {
		delete(c.byTree, c.order[0])
		c.order = c.order[1:]
	}
	return layout, nil
}

// touch moves a tree's id to the most recent place.
func (c *Layouts) touch(id string) {
	c.order = slices.DeleteFunc(c.order, func(held string) bool { return held == id })
	c.order = append(c.order, id)
}
