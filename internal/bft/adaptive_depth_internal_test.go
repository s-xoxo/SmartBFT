// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// These tests cover the adaptive depth (Configuration.AdaptiveDepth): the lag a leader's view reports for
// its followers, the depth the governor derives from it, and the tokens the controller withholds for it,
// so that len(tokens) + in flight + parked + withheld == W throughout.

func TestDepthGovernor(t *testing.T) {
	t.Run("keeps the depth without a lagging follower", func(t *testing.T) {
		g := NewDepthGovernor(4)
		for range 20 {
			require.Equal(t, uint64(4), g.OnDecision(0))
			require.Equal(t, uint64(4), g.OnDecision(3))
		}
	})

	t.Run("halves the depth while a follower lags and raises it by one after", func(t *testing.T) {
		g := NewDepthGovernor(4)
		require.Equal(t, uint64(2), g.OnDecision(4))
		// W decisions pass before the lag is judged again.
		for range 4 {
			require.Equal(t, uint64(2), g.OnDecision(9))
		}
		require.Equal(t, uint64(1), g.OnDecision(9))
		for range 12 {
			require.Equal(t, uint64(1), g.OnDecision(9), "the depth is never below one")
		}
		// Between the thresholds the depth is kept.
		require.Equal(t, uint64(1), g.OnDecision(3))
		for depth := uint64(2); depth <= 4; depth++ {
			require.Equal(t, depth, g.OnDecision(2))
			for range 4 {
				require.Equal(t, depth, g.OnDecision(0))
			}
		}
		require.Equal(t, uint64(4), g.OnDecision(0), "the depth is never above the pipeline depth")
	})

	t.Run("reset returns to the pipeline depth", func(t *testing.T) {
		g := NewDepthGovernor(4)
		require.Equal(t, uint64(2), g.OnDecision(4))
		g.Reset()
		require.Equal(t, uint64(4), g.Depth())
		require.Equal(t, uint64(2), g.OnDecision(4), "a reset governor judges the first decision")
	})

	t.Run("depth of one or unset", func(t *testing.T) {
		for _, depth := range []uint64{0, 1} {
			g := NewDepthGovernor(depth)
			require.Equal(t, uint64(1), g.OnDecision(100))
			require.Equal(t, uint64(1), g.OnDecision(0))
		}
	})
}

// TestViewFollowerLag covers what a leader's view reports: zero while every follower votes, the number of
// sequences delivered past the last vote of a follower that stopped voting, and zero again once that follower
// is too far behind to catch up without a sync.
func TestViewFollowerLag(t *testing.T) {
	// deliver proposes the sequence and delivers it with the votes of the given followers.
	deliver := func(t *testing.T, f *windowFixture, seq uint64, voters ...uint64) {
		proposal := windowProposal(seq, windowDecisionsFor(seq))
		f.view.Propose(proposal)
		require.NotNil(t, f.comm.nextBroadcast(t, "a pre-prepare").GetPrePrepare())
		require.NotNil(t, f.comm.nextBroadcast(t, "a prepare").GetPrepare())
		f.prepareAndCommit(t, seq, proposal.Digest(), voters...)
		f.decider.next(t, "a decision")
	}
	digestOf := func(seq uint64) string {
		return windowProposal(seq, windowDecisionsFor(seq)).Digest()
	}

	t.Run("leader of six nodes", func(t *testing.T) {
		// Six nodes tolerate one fault with a quorum of four: the leader delivers with nodes 2, 3 and 4, and
		// of nodes 5 and 6 the one furthest behind is not counted.
		const depth = 2
		f := newWindowView(windowLeader, depth)
		v := f.view
		v.AdaptiveDepth = true
		v.N, v.NodesList, v.Quorum = 6, []uint64{1, 2, 3, 4, 5, 6}, 4
		v.Start()
		defer v.Abort()

		low := windowLow
		// Node 6 never votes, and node 5 votes for the first sequence: nobody that counts lags.
		v.HandleMessage(5, prepareMsg(low, digestOf(low), false))
		deliver(t, f, low, 2, 3, 4)
		require.Zero(t, v.FollowerLag())

		// Node 5 stops voting: its lag grows by one with every delivery, up to the limit.
		limit := followerLagLimit(depth)
		for lag := uint64(1); lag <= limit; lag++ {
			deliver(t, f, low+lag, 2, 3, 4)
			require.Equal(t, lag, v.FollowerLag())
		}
		// Past the limit node 5 cannot catch up from what the leader sends, and is left out as well.
		deliver(t, f, low+limit+1, 2, 3, 4)
		require.Zero(t, v.FollowerLag())

		// Node 5 is back (after a sync) and votes for the sequence in flight: it counts again, without a lag.
		next := low + limit + 2
		v.HandleMessage(5, commitMsg(next, digestOf(next), 5, false))
		deliver(t, f, next, 2, 3, 4)
		require.Zero(t, v.FollowerLag())
		deliver(t, f, next+1, 2, 3, 4)
		require.Equal(t, uint64(1), v.FollowerLag())

		// Node 6 votes while node 5 does not: node 5 is now the one furthest behind, and is not counted.
		v.HandleMessage(6, prepareMsg(next+2, digestOf(next+2), false))
		deliver(t, f, next+2, 2, 3, 4)
		require.Zero(t, v.FollowerLag())
	})

	t.Run("one follower of four nodes cannot make the leader see a lag", func(t *testing.T) {
		const depth = 2
		f := newWindowView(windowLeader, depth)
		v := f.view
		v.AdaptiveDepth = true
		v.Start()
		defer v.Abort()

		// Node 4 never votes. The other two followers are the ones the quorum waits for.
		for seq := windowLow; seq <= windowLow+2*followerLagLimit(depth); seq++ {
			deliver(t, f, seq, 2, 3)
			require.Zero(t, v.FollowerLag())
		}
	})

	t.Run("not tracked without adaptive depth, with a depth of one, or on a follower", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			self     uint64
			depth    uint64
			adaptive bool
		}{
			{name: "flag off", self: windowLeader, depth: 2},
			{name: "depth one", self: windowLeader, depth: 1, adaptive: true},
			{name: "follower", self: 2, depth: 2, adaptive: true},
		} {
			f := newWindowView(tc.self, tc.depth)
			f.view.AdaptiveDepth = tc.adaptive
			f.view.setup()
			require.Nil(t, f.view.followerNext, tc.name)
			f.view.recordFollowerVote(4, windowLow+5, prepareMsg(windowLow+5, "", false))
			f.view.ProposalSequence += 3
			f.view.updateFollowerLag()
			require.Zero(t, f.view.FollowerLag(), tc.name)
		}
	})
}

// TestControllerWithholdsTokensWhileFollowerLags follows the tokens of a leader with a depth of four through
// a follower that lags and catches up: decisions return no token until the depth in effect is reached, one
// each while it is kept, and the withheld ones when it is raised again. A new view starts with all four.
func TestControllerWithholdsTokensWhileFollowerLags(t *testing.T) {
	const depth = 4
	builder := &fakeProposerBuilder{phase: COMMITTED}
	c, _ := newWindowController(1, depth, builder)
	c.DepthGovernor = NewDepthGovernor(depth)
	c.currViewNumber = 0
	c.startView(1)
	view := builder.built[0]

	inFlight := 0
	// proposeAll takes every token, as the proposer does when requests are waiting.
	proposeAll := func() {
		for len(c.leaderToken) > 0 {
			<-c.leaderToken
			inFlight++
		}
	}
	// decide delivers one proposal in flight and checks the token invariant.
	decide := func() {
		t.Helper()
		c.decide(newDecision(t, view))
		inFlight--
		require.Equal(t, depth, len(c.leaderToken)+inFlight+int(c.withheldTokens))
		require.Equal(t, depth, int(c.DepthGovernor.Depth())+int(c.withheldTokens)+max(0, inFlight+len(c.leaderToken)-int(c.DepthGovernor.Depth())))
	}

	proposeAll()
	require.Equal(t, 4, inFlight)

	// A follower lags by a whole window: the depth in effect is two, and the next two decisions return nothing.
	view.lag = depth
	decide()
	require.Empty(t, c.leaderToken)
	require.Equal(t, uint64(2), c.DepthGovernor.Depth())
	decide()
	require.Empty(t, c.leaderToken)
	require.Equal(t, uint64(2), c.withheldTokens)
	require.Equal(t, 2, inFlight)

	// At the depth in effect a decision returns its token.
	for range 3 {
		decide()
		require.Len(t, c.leaderToken, 1)
		proposeAll()
		require.Equal(t, 2, inFlight)
	}

	// The follower still lags: the depth in effect is one.
	decide()
	require.Empty(t, c.leaderToken)
	require.Equal(t, uint64(1), c.DepthGovernor.Depth())
	require.Equal(t, uint64(3), c.withheldTokens)
	for range 8 {
		decide()
		require.Len(t, c.leaderToken, 1, "a token always remains in circulation")
		proposeAll()
		require.Equal(t, 1, inFlight)
	}

	// The follower caught up: every W decisions one more token is issued, up to the pipeline depth.
	view.lag = 0
	for want := 2; want <= depth; want++ {
		decide()
		require.Equal(t, uint64(want), c.DepthGovernor.Depth())
		require.Len(t, c.leaderToken, 2, "the token of the decision and one that was withheld")
		proposeAll()
		for range depth {
			decide()
			proposeAll()
			require.Equal(t, want, inFlight)
		}
	}
	require.Zero(t, c.withheldTokens)

	// A view that is replaced while tokens are withheld: the next one starts with W tokens.
	view.lag = depth
	decide()
	require.Equal(t, uint64(1), c.withheldTokens)
	require.True(t, c.abortView(0))
	c.startView(1)
	require.Len(t, c.leaderToken, depth)
	require.Zero(t, c.withheldTokens)
	require.Equal(t, uint64(depth), c.DepthGovernor.Depth())
}

// TestControllerWithoutDepthGovernor is the default: the lag of a follower changes nothing.
func TestControllerWithoutDepthGovernor(t *testing.T) {
	const depth = 4
	builder := &fakeProposerBuilder{phase: COMMITTED}
	c, _ := newWindowController(1, depth, builder)
	c.currViewNumber = 0
	c.startView(1)
	view := builder.built[0]
	view.lag = 3 * depth

	for range depth {
		<-c.leaderToken
	}
	for i := 1; i <= depth; i++ {
		c.decide(newDecision(t, view))
		require.Len(t, c.leaderToken, i)
	}
	require.Zero(t, c.withheldTokens)
}
