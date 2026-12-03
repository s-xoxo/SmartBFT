// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestAdaptiveDepthFollowerBehind runs a depth-4 pipeline with AdaptiveDepth and a follower that trails the
// others: node 4 gets the votes of nodes 2 and 3 eight sequences late, as in TestPipelineFollowerBehindKeepsUp.
// The leader sees the votes of node 4 fall a window behind its deliveries and lowers the depth in effect to
// two and then to one, keeps it there while node 4 trails, and raises it back to four once the held votes
// are released and node 4 caught up. Every node delivers the same records in order, node 4 without a sync.
func TestAdaptiveDepthFollowerBehind(t *testing.T) {
	t.Parallel()
	const (
		depth    = 4
		lag      = 2 * depth
		perRound = 8
	)
	c := newWindowCluster(t, depth, func(n *App) { n.Consensus.Config.AdaptiveDepth = true })
	defer c.network.Shutdown()

	node := c.network.GetByID(4)
	node.Lock()
	lagging := &laggingHandler{
		handler: node.h,
		lag:     lag,
		peers:   map[uint64]bool{2: true, 3: true},
		held:    make(map[uint64][]heldVote),
		seen:    make(map[seenVote]bool),
	}
	node.h = lagging
	node.Unlock()
	syncsAtStart := c.logs.count(4, "Synchronizer returned")

	total := 0
	round := func(nodes []int) {
		c.submit(perRound)
		c.collectFrom(nodes, perRound, time.Minute)
		total += perRound
	}

	for range 4 {
		round([]int{1, 2, 3})
	}
	c.logs.waitFor(t, 1, "Pipeline depth in effect: 4 --> 2")
	c.logs.waitFor(t, 1, "Pipeline depth in effect: 2 --> 1")
	lowered := c.logs.count(1, "Pipeline depth in effect")

	// While node 4 trails the depth stays at one.
	for range 2 {
		round([]int{1, 2, 3})
	}
	require.Equal(t, lowered, c.logs.count(1, "Pipeline depth in effect"), "the depth must stay lowered while node 4 trails")

	lagging.flush()
	c.collectFrom([]int{4}, total, time.Minute)

	// Node 4 keeps up now: the depth returns to four.
	for range 3 {
		round([]int{1, 2, 3, 4})
	}
	c.logs.waitFor(t, 1, "Pipeline depth in effect: 3 --> 4")

	records := make([][]*AppRecord, len(c.nodes))
	for i := range c.nodes {
		records[i] = c.deliveredSoFar(i + 1)
		require.Len(t, records[i], total)
	}
	requireIdenticalInOrder(t, records, 1)
	require.Equal(t, syncsAtStart, c.logs.count(4, "Synchronizer returned"), "node 4 must catch up without a sync")
	for id := uint64(2); id <= 4; id++ {
		require.Zero(t, c.logs.count(id, "Pipeline depth in effect"), "only the leader governs the depth")
	}
}
