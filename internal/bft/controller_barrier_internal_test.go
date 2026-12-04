// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// These tests cover the leader side of a barrier (api.PipelineBarrier): after proposing a barrier the leader
// proposes nothing until the barrier is delivered. The tokens it takes meanwhile are parked and come back with
// the decision, so that len(tokens) + in flight + parked == W throughout.

// barrierDecision is a decision of the given view whose proposal the payloadBarrier of the tests takes for a barrier.
func barrierDecision(t *testing.T, view Proposer) decision {
	d := newDecision(t, view)
	d.proposal.Payload = []byte("B")
	return d
}

func TestControllerParksTokensBehindBarrier(t *testing.T) {
	const depth = 3
	builder := &fakeProposerBuilder{phase: COMMITTED}
	c, _ := newWindowController(1, depth, builder)
	barrier := &payloadBarrier{payload: 'B'}
	c.Barrier = barrier
	batcher := &fakeBatcher{batches: [][][]byte{{[]byte("n1")}, {[]byte("B")}, {[]byte("n2")}, {[]byte("n3")}}}
	c.Batcher = batcher
	c.currViewNumber = 0
	c.startView(1, nil)
	view := builder.built[0]
	require.Len(t, c.leaderToken, depth)

	c.propose(<-c.leaderToken) // n1
	c.propose(<-c.leaderToken) // the barrier
	require.Equal(t, 2, view.proposals())

	// The third token is parked: no batch is built behind the barrier.
	c.propose(<-c.leaderToken)
	require.Equal(t, 2, view.proposals())
	require.Equal(t, 2, batcher.calls)
	require.Empty(t, c.leaderToken)

	// The proposal below the barrier is delivered: its token is parked too.
	c.decide(newDecision(t, view))
	require.Len(t, c.leaderToken, 1)
	c.propose(<-c.leaderToken)
	require.Equal(t, 2, view.proposals())
	require.Equal(t, 2, batcher.calls)

	// The barrier is delivered: its own token and the two parked ones are issued.
	c.decide(barrierDecision(t, view))
	require.Len(t, c.leaderToken, depth)
	c.propose(<-c.leaderToken)
	c.propose(<-c.leaderToken)
	require.Equal(t, 4, view.proposals())
	require.Len(t, c.leaderToken, 1)

	// A decision that is not a barrier returns one token, as before.
	c.decide(newDecision(t, view))
	require.Len(t, c.leaderToken, 2)
}

func TestControllerBarrierOfPreviousViewReleasesNothing(t *testing.T) {
	const depth = 3
	builder := &fakeProposerBuilder{phase: COMMITTED}
	c, _ := newWindowController(1, depth, builder)
	c.Barrier = &payloadBarrier{payload: 'B'}
	c.Batcher = &fakeBatcher{batches: [][][]byte{{[]byte("B")}}}
	c.currViewNumber = 0
	c.startView(1, nil)
	previous := builder.built[0]

	c.propose(<-c.leaderToken) // the barrier
	c.propose(<-c.leaderToken) // parked
	require.Equal(t, 1, previous.proposals())

	// The view is replaced while its barrier is in flight: the new view issues its own tokens and the parked
	// ones are forgotten, so the barrier decided by the new view returns its own token only.
	require.True(t, c.abortView(0, nil))
	c.startView(1, nil)
	current := builder.built[1]
	require.Len(t, c.leaderToken, depth)
	<-c.leaderToken
	<-c.leaderToken
	c.decide(barrierDecision(t, current))
	require.Len(t, c.leaderToken, 2)

	// A token of the new view is not parked behind the barrier of the previous one.
	c.Batcher = &fakeBatcher{batches: [][][]byte{{[]byte("n1")}}}
	c.propose(<-c.leaderToken)
	require.Equal(t, 1, current.proposals())
}

func TestControllerParksStartTokensBehindRestoredBarrier(t *testing.T) {
	const depth = 3
	builder := &fakeProposerBuilder{phase: PROPOSED, barrierRestored: true}
	c, _ := newWindowController(1, depth, builder)
	c.Barrier = &payloadBarrier{payload: 'B'}
	c.currViewNumber = 0
	c.startView(1, nil)
	require.Empty(t, c.leaderToken, "the tokens of the view wait for the barrier it restored")

	c.decide(barrierDecision(t, c.currView))
	require.Len(t, c.leaderToken, depth, "the token of the barrier and the W-1 parked ones")
}

func TestControllerBarrierIgnoredWithDepthOneOrWithoutDetector(t *testing.T) {
	t.Run("depth 1", func(t *testing.T) {
		builder := &fakeProposerBuilder{phase: COMMITTED}
		c, _ := newWindowController(1, 1, builder)
		barrier := &payloadBarrier{payload: 'B'}
		c.Barrier = barrier
		c.Batcher = &fakeBatcher{batches: [][][]byte{{[]byte("B")}, {[]byte("n1")}}}
		c.currViewNumber = 0
		c.startView(1, nil)
		view := builder.built[0]

		c.propose(<-c.leaderToken)
		c.decide(barrierDecision(t, view))
		require.Len(t, c.leaderToken, 1)
		c.propose(<-c.leaderToken)
		require.Equal(t, 2, view.proposals())
		require.Zero(t, barrier.calls.Load(), "a sequential leader never asks whether a proposal is a barrier")
	})

	t.Run("no detector", func(t *testing.T) {
		builder := &fakeProposerBuilder{phase: COMMITTED}
		c, _ := newWindowController(1, 3, builder)
		c.Batcher = &fakeBatcher{batches: [][][]byte{{[]byte("B")}, {[]byte("n1")}}}
		c.currViewNumber = 0
		c.startView(1, nil)
		view := builder.built[0]

		c.propose(<-c.leaderToken)
		c.propose(<-c.leaderToken)
		require.Equal(t, 2, view.proposals(), "without a detector nothing is parked")
		c.decide(barrierDecision(t, view))
		require.Len(t, c.leaderToken, 2)
	})
}
