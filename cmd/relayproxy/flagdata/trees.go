package flagdata

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// defaultHeldTreeBytes is [Config.HeldTreeBytes] when it is zero.
const defaultHeldTreeBytes = 16 << 20

// hold keeps the tree that the validation of a flag file read, under the name of the object that the file becomes, for
// the builder of the generation of this pass. A tree that would take the trees over [Config.HeldTreeBytes] is dropped.
func (c *Consumer) hold(name string, tree *controlplane.FlagsTree, size int) {
	if tree == nil || c.treeBytes+size > c.cfg.HeldTreeBytes {
		return
	}

	if _, held := c.trees[name]; held {
		return
	}

	c.trees[name] = heldTree{tree: tree, size: size}
	c.treeBytes += size
}

// heldTree is a tree that waits for the builder, with the size of the file it was read from.
type heldTree struct {
	tree *controlplane.FlagsTree
	size int
}

// handOver gives the tree of every object of the content that has one held, and forgets it: the builder owns the tree
// from then on, and this consumer reads it no more.
func (c *Consumer) handOver(objects map[string]flagruntime.Object) {
	for name, held := range c.trees {
		obj, ok := objects[name]
		if !ok {
			continue
		}

		obj.Tree = held.tree
		objects[name] = obj

		delete(c.trees, name)

		c.treeBytes -= held.size
	}
}

// dropTrees forgets the trees that were not handed over: a tree is kept for one pass.
func (c *Consumer) dropTrees() {
	clear(c.trees)

	c.treeBytes = 0
}
