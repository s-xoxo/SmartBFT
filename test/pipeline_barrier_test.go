// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"fmt"
	"testing"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/stretchr/testify/require"
)

// TestReconfigFlushesPipeline runs a depth-3 pipeline through a reconfiguration that advances the verification
// sequence. The reconfig request is proposed while two proposals are in flight (their commits are held) and
// more requests wait behind it. The proposal that carries it is a barrier (api.PipelineBarrier): no node
// processes it before the two below it are delivered, the leader proposes nothing above it before it is
// delivered, and so every proposal is verified with the verification sequence it was assembled with: no
// proposal is rejected, no view changes, and every node delivers the same records in order.
func TestReconfigFlushesPipeline(t *testing.T) {
	t.Parallel()
	c := newWindowCluster(t, 3, func(n *App) {
		n.clientsToRevoke = []string{"bob"} // delivering the reconfig advances the verification sequence
	})
	defer c.network.Shutdown()

	release := holdCommits(c.nodes, []uint64{2, 3, 4}, []uint64{1, 2, 3, 4})
	c.submit(2)
	c.nodes[0].Submit(Request{
		ClientID: "reconfig",
		ID:       "reconfig",
		Reconfig: Reconfig{
			InLatestDecision: true,
			CurrentNodes:     nodesToInt(c.nodes[0].Node.Nodes()),
			CurrentConfig:    recconfigToInt(types.Reconfig{CurrentConfig: c.nodes[0].Consensus.Config}).CurrentConfig,
		},
	})
	c.submit(3)
	// The leader took the barrier as sequence 3 while sequences 1 and 2 are in flight.
	c.logs.waitFor(t, 1, "Proposing proposal sequence 3 in view 0")
	require.Zero(t, c.logs.count(1, "Deciding on seq"), "the barrier must be proposed before any decision")
	release()

	records := c.collect(6)
	requireIdenticalInOrder(t, records, 1)
	require.Len(t, records[0][2].Batch.Requests, 1)
	require.True(t, requestFromBytes(records[0][2].Batch.Requests[0]).Reconfig.InLatestDecision, "sequence 3 carries the reconfig")

	const barrierSeq = 3
	for id := uint64(1); id <= 4; id++ {
		// The barrier was processed after the sequence below it was decided, and the sequence above it
		// after the barrier was decided.
		for _, seq := range []int{barrierSeq, barrierSeq + 1} {
			processed := c.logs.indexOf(id, fmt.Sprintf("Processed proposal with seq %d", seq))
			decidedBelow := c.logs.indexOf(id, fmt.Sprintf("Deciding on seq %d", seq-1))
			require.GreaterOrEqual(t, decidedBelow, 0, "node %d decided sequence %d", id, seq-1)
			require.Greater(t, processed, decidedBelow, "node %d processed sequence %d before sequence %d was decided", id, seq, seq-1)
		}
		require.Zero(t, c.logs.count(id, "received bad proposal"), "node %d rejected a proposal", id)
		require.Zero(t, c.logs.count(id, "Expected verification sequence"), "node %d saw a stale verification sequence", id)
		require.Zero(t, c.logs.count(id, "Starting view with number 1"), "node %d changed the view", id)
	}
	// The leader proposed nothing above the barrier before the barrier was decided.
	proposedAbove := c.logs.indexOf(1, fmt.Sprintf("Proposing proposal sequence %d in view 0", barrierSeq+1))
	require.Greater(t, proposedAbove, c.logs.indexOf(1, fmt.Sprintf("Deciding on seq %d", barrierSeq)))
}
