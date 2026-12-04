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

// TestAdaptiveDepthOneFollowerBehind runs a depth-4 pipeline with AdaptiveDepth and a follower that trails the
// others: node 4 gets the votes of nodes 2 and 3 eight sequences late, as in TestPipelineFollowerBehindKeepsUp.
// With four nodes one follower is as many as may be faulty, and the leader does not count it: the depth in
// effect stays at four, however far the votes of node 4 fall behind. Every node delivers the same records in
// order, node 4 without a sync.
func TestAdaptiveDepthOneFollowerBehind(t *testing.T) {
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

	for range 6 {
		round([]int{1, 2, 3})
	}

	lagging.flush()
	c.collectFrom([]int{4}, total, time.Minute)

	for range 2 {
		round([]int{1, 2, 3, 4})
	}

	records := make([][]*AppRecord, len(c.nodes))
	for i := range c.nodes {
		records[i] = c.deliveredSoFar(i + 1)
		require.Len(t, records[i], total)
	}
	requireIdenticalInOrder(t, records, 1)
	require.Equal(t, syncsAtStart, c.logs.count(4, "Synchronizer returned"), "node 4 must catch up without a sync")
	for id := uint64(1); id <= 4; id++ {
		require.Zero(t, c.logs.count(id, "Pipeline depth in effect"), "one follower behind must not change the depth")
	}
}
