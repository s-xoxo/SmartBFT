// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

// TestSyncKeepsInFlightEvidence covers a follower that syncs while it has prepared proposals above what the sync
// brings: three proposals are prepared everywhere, the first is decided by three nodes, and the fourth node,
// which received no commit, catches up on it through a sync. Its view restarts with the same number, takes the
// two prepared proposals over, and in the view change that follows the node reports both, so that the new view
// commits them. Without the evidence the sync would have deleted them and the node would report none, while
// having sent a commit for each.
func TestSyncKeepsInFlightEvidence(t *testing.T) {
	var behind, suffix atomic.Bool
	behind.Store(true)
	suffix.Store(true)
	c := newViewChangeCluster(t, nil, func(n *App, msg *smartbftprotos.Message) bool {
		commit := msg.GetCommit()
		if commit == nil {
			return false
		}
		return (behind.Load() && n.ID == 4) || (suffix.Load() && commit.GetSeq() >= 2)
	})
	defer c.shutdown()

	c.submitTo(1, 3)
	requireIdenticalInOrder(t, c.collectFrom([]int{1, 2, 3}, 1, 30*time.Second), 1)
	for _, n := range []uint64{1, 2, 3, 4} {
		c.logs.waitFor(t, n, "Processed prepares for proposal with seq 3")
	}

	// Node 4 stays one sequence behind the leader without progress, and syncs.
	c.logs.waitForWithin(t, 4, "View 0 restarts with 2 proposals in flight, sequences 2 to 3", 60*time.Second)
	requireIdenticalInOrder(t, c.collectFrom([]int{4}, 1, 30*time.Second), 1)

	behind.Store(false)
	suffix.Store(false)
	c.stopHeartbeats(1)

	for _, n := range []uint64{1, 2, 3, 4} {
		c.logs.waitForWithin(t, n, "Starting view with number 1, sequence 4", 60*time.Second)
		require.Positive(t, c.logs.count(n, "reports 2 proposals in flight in its view data for view 1"), "node %d must report its two prepared proposals", n)
	}
	records := c.collectFrom([]int{1, 2, 3, 4}, 2, 60*time.Second)
	requireIdenticalInOrder(t, records, 2)

	c.submitTo(2, 1)
	requireIdenticalInOrder(t, c.collectFrom([]int{1, 2, 3, 4}, 1, 60*time.Second), 4)
}
