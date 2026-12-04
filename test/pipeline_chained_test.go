// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

// These tests run an application that chains its proposals as a ledger chains its blocks (App.chained): the
// header of a proposal is a hash of the proposal before it, the verifier rejects a proposal that does not
// follow its predecessor, and a delivery that breaks the chain panics. With a pipeline the predecessor of a
// proposal is usually still in flight, so the application is told which one it is (api.PipelineAssembler,
// api.PipelineVerifier) instead of taking the last one it delivered.

// requireChained checks that the header of every record is derived from the record before it, from the first
// record the application ever delivered.
func requireChained(t *testing.T, records []*AppRecord) {
	t.Helper()
	prev := types.Proposal{}
	for i, r := range records {
		require.Equal(t, chainHeader(prev), r.Header, "record %d does not follow the one before it", i)
		prev = types.Proposal{Header: r.Header, Payload: r.Batch.toBytes()}
	}
}

func requireNoBadProposal(t *testing.T, c *windowCluster) {
	t.Helper()
	for id := uint64(1); id <= 4; id++ {
		require.Zero(t, c.logs.count(id, "bad proposal"), "node %d rejected a proposal", id)
	}
}

// TestPipelineChainedProposals fills the pipeline of a chained application before anything is decided, then
// runs twenty more requests through it. Every node delivers the same unbroken chain without rejecting a
// proposal or changing the view. With a depth of four the leader assembled and the followers verified
// proposals after ones in flight; with a depth of one the application is never told a previous proposal.
func TestPipelineChainedProposals(t *testing.T) {
	t.Parallel()
	for _, depth := range []int{1, 4} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			t.Parallel()
			c := newWindowCluster(t, uint64(depth), func(n *App) { n.chained = true })
			defer c.network.Shutdown()

			release := holdCommits(c.nodes, []uint64{2, 3, 4}, []uint64{1, 2, 3, 4})
			c.submit(depth)
			c.logs.waitFor(t, 1, fmt.Sprintf("Proposing proposal sequence %d in view 0", depth))
			require.Zero(t, c.logs.count(1, "Deciding on seq"), "the pipeline must be full before any decision")
			release()
			records := c.collect(depth)
			for range 5 {
				c.submit(4)
				group := c.collect(4)
				for i := range records {
					records[i] = append(records[i], group[i]...)
				}
			}

			requireIdenticalInOrder(t, records, 1)
			requireChained(t, records[0])
			requireNoBadProposal(t, c)
			for id := uint64(1); id <= 4; id++ {
				require.Zero(t, c.logs.count(id, "Starting view with number 1"), "node %d changed the view", id)
			}
			if depth == 1 {
				for _, n := range c.nodes {
					require.Zero(t, n.assembledAfter.Load())
					require.Zero(t, n.verifiedAfter.Load())
				}
				return
			}
			require.Positive(t, c.nodes[0].assembledAfter.Load(), "the leader assembled no proposal after one in flight")
			for _, n := range c.nodes[1:] {
				require.Positive(t, n.verifiedAfter.Load(), "node %d verified no proposal after one in flight", n.ID)
			}
		})
	}
}

// TestPipelineChainedLeaderRestart covers a leader of a chained application that restarts with two proposals in
// flight which the followers delivered and it did not: what it proposes next follows the higher of the two it
// restored from its WAL, not the last proposal it delivered, and the followers accept it.
func TestPipelineChainedLeaderRestart(t *testing.T) {
	t.Parallel()
	var leaderLosesCommits atomic.Bool
	leaderLosesCommits.Store(true)
	c := newWindowCluster(t, 3, func(n *App) {
		n.chained = true
		if n.ID == 1 {
			n.LoseMessages(func(msg *smartbftprotos.Message) bool { return leaderLosesCommits.Load() && msg.GetCommit() != nil })
		}
	})
	defer c.network.Shutdown()

	c.submit(2)
	followers := c.collectFrom([]int{2, 3, 4}, 2, 30*time.Second)
	c.logs.waitFor(t, 1, "Processed prepares for proposal with seq 2")
	require.Zero(t, c.logs.count(1, "Deciding on seq"), "the leader must not decide while it loses the commits")

	leaderLosesCommits.Store(false)
	c.nodes[0].RestartSync(false)
	c.logs.waitFor(t, 1, "Restored 2 proposals in flight, sequences 1 to 2")
	c.submit(2)

	leaderRecords := c.collectFrom([]int{1}, 4, 60*time.Second)
	rest := c.collectFrom([]int{2, 3, 4}, 2, 60*time.Second)
	for i := range followers {
		followers[i] = append(followers[i], rest[i]...)
	}
	requireIdenticalInOrder(t, append(leaderRecords, followers...), 1)
	requireChained(t, leaderRecords[0])
	requireNoBadProposal(t, c)
	for id := uint64(1); id <= 4; id++ {
		require.Zero(t, c.logs.count(id, "Starting view with number 1"), "node %d changed the view", id)
	}
}

// TestPipelineChainedViewChange covers a view change of a chained application with three proposals prepared
// and not decided: the new view decides them, and what the new leader proposes continues the chain.
func TestPipelineChainedViewChange(t *testing.T) {
	c := newViewChangeCluster(t, func(n *App) { n.chained = true }, nil)
	defer c.shutdown()

	release := c.prepareWithoutCommits(t, 1, []int{2, 3, 4}, 3)
	release()
	c.stopHeartbeats(1)
	for _, n := range []uint64{1, 2, 3, 4} {
		c.logs.waitFor(t, n, "Starting view with number 1, sequence 1,")
	}
	records := c.collectFrom([]int{1, 2, 3, 4}, 3, 60*time.Second)

	c.submitTo(2, 3)
	more := c.collectFrom([]int{1, 2, 3, 4}, 3, 60*time.Second)
	for i := range records {
		records[i] = append(records[i], more[i]...)
	}
	requireIdenticalInOrder(t, records, 1)
	requireChained(t, records[0])
	requireNoBadProposal(t, c.windowCluster)
}
