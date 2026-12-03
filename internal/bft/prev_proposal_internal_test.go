// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync"
	"testing"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/stretchr/testify/require"
)

// These tests cover the optional extensions api.PipelineAssembler and api.PipelineVerifier: with a depth above
// one a proposal is assembled and verified while the one before it is in flight, and an application that
// implements them is told which one that is. With a depth of one they are never called.

// verifyCall is one verification: the proposal, and the previous proposal the verifier was told, if any.
type verifyCall struct {
	proposal types.Proposal
	prev     *types.Proposal
}

// afterVerifier is a verifier that can be told the previous proposal, and records what it was asked.
type afterVerifier struct {
	fakeVerifier
	mu    sync.Mutex
	calls []verifyCall
}

func (v *afterVerifier) VerifyProposal(proposal types.Proposal) ([]types.RequestInfo, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls = append(v.calls, verifyCall{proposal: proposal})
	return windowRequests, nil
}

func (v *afterVerifier) VerifyProposalAfter(proposal, prev types.Proposal) ([]types.RequestInfo, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.calls = append(v.calls, verifyCall{proposal: proposal, prev: &prev})
	return windowRequests, nil
}

func (v *afterVerifier) verified() []verifyCall {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]verifyCall(nil), v.calls...)
}

// TestViewVerifiesAfterPreviousProposal covers a follower with depth 3: the lowest undelivered sequence is
// verified against the application's state, every sequence above it against the proposal of the sequence
// below it, and a sequence that became the lowest before its pre-prepare arrived against the state again.
func TestViewVerifiesAfterPreviousProposal(t *testing.T) {
	f := newWindowView(2, 3)
	v := f.view
	verifier := &afterVerifier{}
	v.Verifier = verifier
	v.Start()
	defer v.Abort()

	low := windowLow
	proposals := make([]types.Proposal, 5)
	for i := range proposals {
		proposals[i] = windowProposal(low+uint64(i), windowDecisionsFor(low+uint64(i)))
	}
	for i := range 3 {
		v.HandleMessage(windowLeader, prePrepareMsg(low+uint64(i), proposals[i]))
		require.Equal(t, low+uint64(i), f.comm.nextBroadcast(t, "a prepare").GetPrepare().GetSeq())
	}
	require.Equal(t, []verifyCall{
		{proposal: proposals[0]},
		{proposal: proposals[1], prev: &proposals[0]},
		{proposal: proposals[2], prev: &proposals[1]},
	}, verifier.verified())

	// The first sequence is delivered. The fourth still follows a proposal in flight.
	f.prepareAndCommit(t, low, proposals[0].Digest(), windowLeader, 3)
	f.decider.next(t, "the first decision")
	v.HandleMessage(windowLeader, prePrepareMsg(low+3, proposals[3]))
	require.Equal(t, low+3, f.comm.nextBroadcast(t, "a prepare").GetPrepare().GetSeq())
	require.Equal(t, verifyCall{proposal: proposals[3], prev: &proposals[2]}, verifier.verified()[3])

	// Everything in flight is delivered before the pre-prepare of the fifth arrives: it follows the state.
	for i := 1; i <= 3; i++ {
		f.prepareAndCommit(t, low+uint64(i), proposals[i].Digest(), windowLeader, 3)
		f.decider.next(t, "a decision")
	}
	v.HandleMessage(windowLeader, prePrepareMsg(low+4, proposals[4]))
	require.Equal(t, low+4, f.comm.nextBroadcast(t, "a prepare").GetPrepare().GetSeq())
	require.Equal(t, verifyCall{proposal: proposals[4]}, verifier.verified()[4])
}

// TestViewDepthOneNeverVerifiesAfter covers the sequential protocol: the verifier is never told a previous
// proposal, also when the pre-prepare of the next sequence arrives before the current one is delivered.
func TestViewDepthOneNeverVerifiesAfter(t *testing.T) {
	f := newWindowView(2, 1)
	v := f.view
	verifier := &afterVerifier{}
	v.Verifier = verifier
	v.Start()
	defer v.Abort()

	low := windowLow
	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1))
	v.HandleMessage(windowLeader, prePrepareMsg(low, first))
	v.HandleMessage(windowLeader, prePrepareMsg(low+1, second))
	require.Equal(t, low, f.comm.nextBroadcast(t, "the first prepare").GetPrepare().GetSeq())
	f.prepareAndCommit(t, low, first.Digest(), windowLeader, 3)
	f.decider.next(t, "the first decision")
	require.Equal(t, low+1, f.comm.nextBroadcast(t, "the second prepare").GetPrepare().GetSeq())
	require.Equal(t, []verifyCall{{proposal: first}, {proposal: second}}, verifier.verified())
}

// TestViewLastProposal covers what the view reports as the proposal the next one follows: nothing in a view
// that starts clean, the last proposal the leader made, also once it is delivered, the highest of the
// proposals restored from the WAL, and the proposal a view change carried into the view.
func TestViewLastProposal(t *testing.T) {
	low := windowLow
	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1))

	t.Run("proposed", func(t *testing.T) {
		f := newWindowView(windowLeader, 3)
		v := f.view
		v.Start()
		defer v.Abort()
		require.Nil(t, v.LastProposal())

		v.Propose(first)
		require.Equal(t, first, *v.LastProposal())
		v.Propose(second)
		require.Equal(t, second, *v.LastProposal())

		for _, seq := range []uint64{low, low + 1} {
			require.Equal(t, seq, f.comm.nextBroadcast(t, "a pre-prepare").GetPrePrepare().GetSeq())
			require.Equal(t, seq, f.comm.nextBroadcast(t, "a prepare").GetPrepare().GetSeq())
		}
		f.prepareAndCommit(t, low, first.Digest(), 2, 3)
		f.decider.next(t, "the first decision")
		f.prepareAndCommit(t, low+1, second.Digest(), 2, 3)
		f.decider.next(t, "the second decision")
		require.Equal(t, second, *v.LastProposal(), "the last proposal is kept once it is delivered")
	})

	t.Run("restored", func(t *testing.T) {
		v := newWindowView(windowLeader, 3).view
		v.restored = []*restoredSlot{restoredSlotFor(low, first, true), restoredSlotFor(low+1, second, false)}
		v.Phase = PREPARED
		v.setup()
		require.Equal(t, second, *v.LastProposal())
	})

	t.Run("carried by a view change", func(t *testing.T) {
		v := newWindowView(windowLeader, 3).view
		v.Phase = PROPOSED
		v.inFlightProposal = &first
		v.inFlightRequests = windowRequests
		v.setup()
		require.Equal(t, first, *v.LastProposal())
	})
}

// afterAssembler is an assembler that can be told the previous proposal: it puts that one's payload in the
// header of the proposal it assembles, and "none" when it is not told one.
type afterAssembler struct{}

func (afterAssembler) AssembleProposal(metadata []byte, requests [][]byte) types.Proposal {
	return types.Proposal{Header: []byte("none"), Metadata: metadata, Payload: requests[0]}
}

func (afterAssembler) AssembleProposalAfter(metadata []byte, requests [][]byte, prev types.Proposal) types.Proposal {
	return types.Proposal{Header: prev.Payload, Metadata: metadata, Payload: requests[0]}
}

// TestProposerAssemblesAfterLastProposal covers the leader: with a depth above one the assembler is told the
// last proposal of the view, the one the view started with or the one proposed last, and is asked the plain
// way while the view has none. With a depth of one, or an assembler that cannot be told, it is always asked
// the plain way.
func TestProposerAssemblesAfterLastProposal(t *testing.T) {
	batches := func() *fakeBatcher {
		return &fakeBatcher{batches: [][][]byte{{[]byte("r1")}, {[]byte("r2")}, {[]byte("r3")}}}
	}
	headers := func(v *fakeView) []string {
		v.mu.Lock()
		defer v.mu.Unlock()
		var res []string
		for _, p := range v.proposed {
			res = append(res, string(p.Header))
		}
		return res
	}

	t.Run("depth 3", func(t *testing.T) {
		c, _ := newWindowController(1, 3, &fakeProposerBuilder{phase: COMMITTED})
		c.Assembler = afterAssembler{}
		c.Batcher = batches()
		view := newFakeView(1)
		for range 3 {
			c.propose(view)
		}
		require.Equal(t, []string{"none", "r1", "r2"}, headers(view))
	})

	t.Run("depth 3, the view starts with a proposal", func(t *testing.T) {
		c, _ := newWindowController(1, 3, &fakeProposerBuilder{phase: COMMITTED})
		c.Assembler = afterAssembler{}
		c.Batcher = batches()
		view := newFakeView(1)
		view.last = &types.Proposal{Payload: []byte("carried")}
		for range 2 {
			c.propose(view)
		}
		require.Equal(t, []string{"carried", "r1"}, headers(view))
	})

	t.Run("depth 1", func(t *testing.T) {
		c, _ := newWindowController(1, 1, &fakeProposerBuilder{phase: COMMITTED})
		c.Assembler = afterAssembler{}
		c.Batcher = batches()
		view := newFakeView(1)
		for range 3 {
			c.propose(view)
		}
		require.Equal(t, []string{"none", "none", "none"}, headers(view))
	})

	t.Run("depth 3, a plain assembler", func(t *testing.T) {
		c, _ := newWindowController(1, 3, &fakeProposerBuilder{phase: COMMITTED})
		c.Batcher = batches()
		view := newFakeView(1)
		for range 3 {
			c.propose(view)
		}
		require.Equal(t, 3, view.proposals())
		require.Equal(t, []string{"", "", ""}, headers(view))
	})
}
