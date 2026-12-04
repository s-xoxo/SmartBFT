// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// These tests cover what a node with a pipeline depth above one keeps about the proposals it has in flight
// when its view ends without a view change: the prepared flag of a proposal survives the view that restarts
// with the same number, that view takes the proposals over, a second proposal for a sequence of the view is
// refused, and the commit of a proposal carried by a view change is recorded as evidence. With a depth of
// one none of it applies.

// proposedRecordFor is the record a view writes when it accepts the pre-prepare of the proposal.
func proposedRecordFor(seq uint64, proposal types.Proposal) *protos.ProposedRecord {
	return &protos.ProposedRecord{
		PrePrepare: prePrepareMsg(seq, proposal).GetPrePrepare(),
		Prepare:    prepareMsg(seq, proposal.Digest(), false).GetPrepare(),
	}
}

func preparedAt(ifp *InFlightData, seq uint64) (prepared, exists bool) {
	for _, e := range ifp.inFlightEntries() {
		if e.seq == seq {
			return e.prepared, true
		}
	}
	return false, false
}

func TestInFlightKeepsEvidenceOfTheSameProposal(t *testing.T) {
	low := windowLow
	proposal := windowProposal(low, windowDecisionsFor(low))
	other := proposal
	other.Payload = []byte{99}

	t.Run("kept: the same proposal stored again stays prepared", func(t *testing.T) {
		ifp := &InFlightData{KeepEvidence: true}
		ifp.StoreProposalAt(low, proposal)
		require.True(t, ifp.StorePrepares(windowView, low))
		ifp.StoreProposalAt(low, proposal)
		prepared, exists := preparedAt(ifp, low)
		require.True(t, exists)
		require.True(t, prepared)

		ifp.StoreProposalAt(low, other)
		prepared, exists = preparedAt(ifp, low)
		require.True(t, exists)
		require.False(t, prepared, "another proposal replaces the entry, as before")
	})

	t.Run("not kept: storing the proposal again starts the entry over, as it always did", func(t *testing.T) {
		ifp := &InFlightData{}
		ifp.StoreProposalAt(low, proposal)
		require.True(t, ifp.StorePrepares(windowView, low))
		ifp.StoreProposalAt(low, proposal)
		prepared, exists := preparedAt(ifp, low)
		require.True(t, exists)
		require.False(t, prepared)
	})
}

func TestInFlightConflicts(t *testing.T) {
	low := windowLow
	proposal := windowProposal(low, windowDecisionsFor(low))
	other := proposal
	other.Payload = []byte{99}

	var none *InFlightData
	require.False(t, none.conflicts(windowView, low, other.Digest()))

	ifp := &InFlightData{KeepEvidence: true}
	require.False(t, ifp.conflicts(windowView, low, other.Digest()), "nothing in flight")
	ifp.StoreProposalAt(low, proposal)
	require.False(t, ifp.conflicts(windowView, low, proposal.Digest()), "the proposal in flight itself")
	require.True(t, ifp.conflicts(windowView, low, other.Digest()), "another proposal of the same view")
	require.False(t, ifp.conflicts(windowView+1, low, other.Digest()), "a proposal of a later view replaces it")
	require.False(t, ifp.conflicts(windowView, low+1, other.Digest()), "another sequence")
}

func TestInFlightRestartSlots(t *testing.T) {
	low := windowLow
	state := &PersistedState{InFlightProposal: &InFlightData{KeepEvidence: true}, Logger: zap.NewNop().Sugar()}
	ifp := state.InFlightProposal
	proposals := make(map[uint64]types.Proposal)
	for _, seq := range []uint64{low, low + 1, low + 3} {
		proposals[seq] = windowProposal(seq, windowDecisionsFor(seq))
		state.storeProposal(proposedRecordFor(seq, proposals[seq]))
	}
	commit := commitMsg(low, proposals[low].Digest(), 2, false)
	state.storePrepared(commit)

	var none *InFlightData
	require.Empty(t, none.restartSlots(windowView, low, 4))
	require.Empty(t, none.proposalsFrom(low, 4))

	slots := ifp.restartSlots(windowView, low, 4)
	require.Len(t, slots, 2, "the proposals are taken up to the first gap")
	require.Equal(t, low, slots[0].seq)
	require.EqualValues(t, PREPARED, slots[0].phase())
	require.Same(t, commit, slots[0].commit)
	require.Equal(t, windowDecisionsFor(low), slots[0].decisionsInView)
	require.Equal(t, proposals[low], *slots[0].proposal)
	require.Equal(t, low+1, slots[1].seq)
	require.EqualValues(t, PROPOSED, slots[1].phase())
	require.NotNil(t, slots[1].proposed)

	require.Len(t, ifp.restartSlots(windowView, low, 1), 1, "at most the depth")
	require.Empty(t, ifp.restartSlots(windowView, low+2, 4), "nothing at the first sequence")
	require.Empty(t, ifp.restartSlots(windowView+1, low, 4), "the proposals of another view are not taken over")
	require.Equal(t, []types.Proposal{proposals[low], proposals[low+1]}, ifp.proposalsFrom(low, 4))

	// A proposal a view change carried was not recorded by a view: there is nothing to restart it from.
	carried := &InFlightData{KeepEvidence: true}
	carried.StoreProposalAt(low, proposals[low])
	require.True(t, carried.StorePrepares(windowView, low))
	require.Empty(t, carried.restartSlots(windowView, low, 4))

	// A prepared flag that comes back after the proposal was stored again keeps the records.
	state.storeProposal(proposedRecordFor(low, proposals[low]))
	require.Same(t, commit, ifp.restartSlots(windowView, low, 1)[0].commit)
}

func newEvidenceProposalMaker(depth uint64) (*ProposalMaker, *PersistedState) {
	state := &PersistedState{InFlightProposal: &InFlightData{KeepEvidence: depth > 1}, Logger: zap.NewNop().Sugar()}
	return &ProposalMaker{
		N:                windowN,
		NodesList:        []uint64{1, 2, 3, 4},
		SelfID:           2,
		Logger:           zap.NewNop().Sugar(),
		MetricsBlacklist: api.NewMetricsBlacklist(&disabled.Provider{}),
		MetricsView:      api.NewMetricsView(&disabled.Provider{}),
		Verifier:         fakeVerifier{},
		State:            state,
		InMsqQSize:       100,
		ViewSequences:    &atomic.Value{},
		Checkpoint:       &types.Checkpoint{},
		PipelineDepth:    depth,
		InFlight:         state.InFlightProposal,
	}, state
}

// TestProposerTakesOverInFlight covers the view that restarts with the same number and leader, which is what
// a sync does: with a depth above one it starts with the proposals the instance before it had in flight, in
// their phases, as a restart of the node restores them from the WAL.
func TestProposerTakesOverInFlight(t *testing.T) {
	low := windowLow
	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1))
	// What the first instance of the view recorded: two proposals, the lowest prepared.
	record := func(state *PersistedState) {
		state.storeProposal(proposedRecordFor(low, first))
		state.storeProposal(proposedRecordFor(low+1, second))
		state.storePrepared(commitMsg(low, first.Digest(), 2, false))
	}
	build := func(pm *ProposalMaker, view, seq, decisions uint64) (*View, Phase) {
		proposer, phase := pm.NewProposer(windowLeader, seq, view, decisions, windowQuorum)
		return proposer.(*View), phase
	}

	t.Run("the same view again", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(2)
		v, phase := build(pm, windowView, low, windowDecisions)
		require.EqualValues(t, COMMITTED, phase)
		require.Empty(t, v.restored)
		record(state)

		v, phase = build(pm, windowView, low, windowDecisions)
		require.EqualValues(t, PREPARED, phase)
		require.Len(t, v.restored, 2)
		require.Equal(t, low, v.restored[0].seq)
		require.NotNil(t, v.restored[0].commit)
		require.Equal(t, windowRequests, v.restored[0].requests)
		require.Equal(t, low+1, v.restored[1].seq)
		require.Nil(t, v.restored[1].commit)
		require.Equal(t, low, v.ProposalSequence)
		require.Equal(t, windowDecisions, v.DecisionsInView)
		require.Same(t, pm.InFlight, v.InFlight)
	})

	t.Run("the same view after a sync delivered the lowest", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(2)
		build(pm, windowView, low, windowDecisions)
		record(state)
		state.InFlightProposal.pruneDelivered(low)

		v, phase := build(pm, windowView, low+1, windowDecisions+1)
		require.EqualValues(t, PROPOSED, phase)
		require.Len(t, v.restored, 1)
		require.Equal(t, low+1, v.restored[0].seq)
	})

	t.Run("not the first view of the node", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(2)
		record(state) // as the restore from the WAL leaves it; the WAL is what the first view starts from
		v, phase := build(pm, windowView, low, windowDecisions)
		require.EqualValues(t, COMMITTED, phase)
		require.Empty(t, v.restored)
	})

	t.Run("not another view", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(2)
		build(pm, windowView, low, windowDecisions)
		record(state)
		v, phase := build(pm, windowView+1, low, 0)
		require.EqualValues(t, COMMITTED, phase)
		require.Empty(t, v.restored)
	})

	t.Run("not when the view counts other decisions", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(2)
		build(pm, windowView, low, windowDecisions)
		record(state)
		v, phase := build(pm, windowView, low, windowDecisions+1)
		require.EqualValues(t, COMMITTED, phase)
		require.Empty(t, v.restored)
	})

	t.Run("not with a depth of one", func(t *testing.T) {
		pm, state := newEvidenceProposalMaker(1)
		build(pm, windowView, low, windowDecisions)
		state.storeProposal(proposedRecordFor(low, first))
		state.storePrepared(commitMsg(low, first.Digest(), 2, false))
		v, phase := build(pm, windowView, low, windowDecisions)
		require.EqualValues(t, COMMITTED, phase, "the sequential view restarts empty, as it always did")
		require.Empty(t, v.restored)
	})
}

type complaintRecorder struct{ complaints atomic.Int32 }

func (c *complaintRecorder) Complain(uint64, bool) { c.complaints.Add(1) }

// TestViewRefusesSecondProposalOfItsView covers the backstop of the take-over: a follower that holds a
// proposal of the view for a sequence, and did not get it back as a slot, does not prepare another one.
func TestViewRefusesSecondProposalOfItsView(t *testing.T) {
	low := windowLow
	proposal := windowProposal(low, windowDecisionsFor(low))
	other := proposal
	other.Payload = []byte{99}
	const refused = "a second proposal for sequence"

	start := func(depth uint64) (*windowFixture, *complaintRecorder) {
		f := newWindowView(2, depth)
		detector := &complaintRecorder{}
		f.view.FailureDetector = detector
		f.view.InFlight = &InFlightData{KeepEvidence: depth > 1}
		f.view.InFlight.StoreProposalAt(low, proposal)
		require.True(t, f.view.InFlight.StorePrepares(windowView, low))
		f.view.Start()
		return f, detector
	}

	t.Run("depth 2: another proposal is refused and the evidence stays", func(t *testing.T) {
		f, detector := start(2)
		defer f.view.Abort()
		f.view.HandleMessage(windowLeader, prePrepareMsg(low, other))
		f.logs.waitFor(t, refused)
		require.Equal(t, zapcore.WarnLevel, f.logs.level(refused))
		require.Eventually(t, f.view.Stopped, 5*time.Second, time.Millisecond)
		require.Equal(t, int32(1), detector.complaints.Load())
		require.Zero(t, f.comm.broadcastCount(), "no prepare for the second proposal")
		require.Empty(t, f.state.savedSequences())
		prepared, exists := preparedAt(f.view.InFlight, low)
		require.True(t, exists)
		require.True(t, prepared)
		require.False(t, f.view.InFlight.conflicts(windowView, low, proposal.Digest()))
	})

	t.Run("depth 2: the proposal it holds is accepted", func(t *testing.T) {
		f, detector := start(2)
		defer f.view.Abort()
		f.view.HandleMessage(windowLeader, prePrepareMsg(low, proposal))
		require.NotNil(t, f.comm.nextBroadcast(t, "the prepare").GetPrepare())
		require.Zero(t, detector.complaints.Load())
		require.Zero(t, f.logs.count(refused))
	})

	t.Run("depth 1: the sequential view accepts it, as it always did", func(t *testing.T) {
		f, detector := start(1)
		defer f.view.Abort()
		f.view.HandleMessage(windowLeader, prePrepareMsg(low, other))
		prepare := f.comm.nextBroadcast(t, "the prepare")
		require.Equal(t, other.Digest(), prepare.GetPrepare().GetDigest())
		require.Zero(t, detector.complaints.Load())
		require.Zero(t, f.logs.count(refused))
	})
}

// TestViewFollowerRecognisesRestoredPrePrepare covers the follower of a pipelined view that started with
// proposals in flight: the pre-prepare its leader sends again is the one it has, not a second proposal.
func TestViewFollowerRecognisesRestoredPrePrepare(t *testing.T) {
	low := windowLow
	proposal := windowProposal(low, windowDecisionsFor(low))
	f := newWindowView(2, 2)
	v := f.view
	v.restored = []*restoredSlot{restoredSlotFor(low, proposal, false)}
	v.Phase = PROPOSED
	v.Start()
	defer v.Abort()
	require.NotNil(t, f.comm.nextBroadcast(t, "the prepare sent again").GetPrepare())

	v.HandleMessage(windowLeader, prePrepareMsg(low, proposal))
	f.logs.waitFor(t, fmt.Sprintf("Got the pre-prepare for sequence %d again, ignoring it", low))
	require.Zero(t, f.logs.count("without processing previous one"))
}

// TestControllerReservesTakenOverProposals covers the leader whose view restarts with proposals in flight:
// their requests are reserved again after the reservations of the view before were released, so that the
// leader does not propose them a second time.
func TestControllerReservesTakenOverProposals(t *testing.T) {
	const p = uint64(10)
	proposalAt := func(seq uint64) types.Proposal {
		return types.Proposal{Payload: []byte{byte(seq)}, Metadata: MarshalOrPanic(&protos.ViewMetadata{ViewId: 0, LatestSequence: seq})}
	}
	for _, tc := range []struct {
		depth    uint64
		reserved int
	}{{3, 2}, {1, 0}} {
		t.Run(fmt.Sprintf("depth %d", tc.depth), func(t *testing.T) {
			restored := min(uint64(2), tc.depth)
			c, pool := newWindowController(1, tc.depth, &fakeProposerBuilder{phase: PREPARED, restored: restored})
			c.currViewNumber = 0
			c.InFlight.StoreProposal(proposalAt(p))
			if tc.depth > 1 {
				c.InFlight.StoreProposal(proposalAt(p + 1))
			}
			c.startView(p)
			defer c.drainLeaderTokens()

			pool.mu.Lock()
			defer pool.mu.Unlock()
			require.Len(t, pool.reserved, tc.reserved)
			for i, requests := range pool.reserved {
				require.Equal(t, []types.RequestInfo{{ClientID: "c", ID: string([]byte{byte(p) + byte(i)})}}, requests)
			}
		})
	}
}

// TestViewChangerRecordsCarriedCommit covers the commit a node signs for a proposal a view change carried:
// with a depth above one the proposal is recorded as prepared before the commit is sent, so that the next
// view change learns about it from this node. With a depth of one nothing is recorded, as before.
func TestViewChangerRecordsCarriedCommit(t *testing.T) {
	low := windowLow
	carried := windowProposal(low, windowDecisionsFor(low))
	stale := carried
	stale.Payload = []byte{99}
	lastDecision := windowProposal(low-1, windowDecisionsFor(low)-1)

	for _, depth := range []uint64{2, 1} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			checkpoint := &types.Checkpoint{}
			checkpoint.Set(lastDecision, nil)
			comm := newFakeComm()
			ticker := make(chan time.Time)
			inFlight := &InFlightData{KeepEvidence: depth > 1}
			inFlight.StoreProposalAt(low, stale) // what this node held for the sequence, not prepared
			vc := &ViewChanger{
				SelfID:           2,
				N:                windowN,
				NodesList:        []uint64{1, 2, 3, 4},
				quorum:           windowQuorum,
				Logger:           zap.NewNop().Sugar(),
				Comm:             comm,
				Verifier:         fakeVerifier{},
				Signer:           fakeSigner{id: 2},
				State:            &fakeState{},
				Checkpoint:       checkpoint,
				InFlight:         inFlight,
				InMsqQSize:       100,
				ViewSequences:    &atomic.Value{},
				MetricsBlacklist: api.NewMetricsBlacklist(&disabled.Provider{}),
				MetricsView:      api.NewMetricsView(&disabled.Provider{}),
				PipelineDepth:    depth,
				Ticker:           ticker,
				stopChan:         make(chan struct{}),
			}

			done := make(chan bool)
			go func() {
				done <- vc.commitInFlightProposal(prePrepareMsg(low, carried).GetPrePrepare().GetProposal())
			}()
			ticker <- time.Now()
			ticker <- time.Now()
			commit := comm.nextBroadcast(t, "the commit of the carried proposal")
			require.Equal(t, carried.Digest(), commit.GetCommit().GetDigest())

			entries := inFlight.inFlightEntries()
			require.Len(t, entries, 1)
			if depth > 1 {
				require.Equal(t, carried, *entries[0].proposal)
				require.True(t, entries[0].prepared)
			} else {
				require.Equal(t, stale, *entries[0].proposal)
				require.False(t, entries[0].prepared)
			}

			close(vc.stopChan)
			require.False(t, <-done)
		})
	}
}

// proposalOfView is windowProposal with another view number.
func proposalOfView(view, seq uint64) types.Proposal {
	p := windowProposal(seq, windowDecisionsFor(seq))
	p.Metadata = MarshalOrPanic(&protos.ViewMetadata{ViewId: view, LatestSequence: seq, DecisionsInView: windowDecisionsFor(seq)})
	return p
}

// TestInFlightForgetStale covers what a node forgets when a proposal is decided: the proposals above it that
// were built on something else, and nothing more.
func TestInFlightForgetStale(t *testing.T) {
	low := windowLow
	sequences := func(ifp *InFlightData) []uint64 {
		var all []uint64
		for _, e := range ifp.inFlightEntries() {
			all = append(all, e.seq)
		}
		return all
	}

	t.Run("proposals of an earlier view than the decided one", func(t *testing.T) {
		ifp := &InFlightData{KeepEvidence: true}
		decided := proposalOfView(2, low)
		ifp.StoreProposalAt(low, decided)
		ifp.StoreProposalAt(low+1, proposalOfView(1, low+1))
		require.True(t, ifp.StorePrepares(1, low+1))
		ifp.StoreProposalAt(low+2, proposalOfView(2, low+2))
		ifp.StoreProposalAt(low+3, proposalOfView(0, low+3))

		require.Equal(t, []uint64{low + 1, low + 3}, ifp.forgetStale(low, decided))
		require.Equal(t, []uint64{low, low + 2}, sequences(ifp))
		require.Empty(t, ifp.forgetStale(low, decided))
	})

	t.Run("proposals that follow this node's proposal, which was not the decided one", func(t *testing.T) {
		ifp := &InFlightData{KeepEvidence: true}
		// The decided proposal is of an earlier view than what this node holds: a view change carried it.
		decided := proposalOfView(0, low)
		ifp.StoreProposalAt(low, proposalOfView(1, low))
		ifp.StoreProposalAt(low+1, proposalOfView(1, low+1))
		ifp.StoreProposalAt(low+2, proposalOfView(2, low+2))

		require.Equal(t, []uint64{low + 1}, ifp.forgetStale(low, decided))
		require.Equal(t, []uint64{low, low + 2}, sequences(ifp), "the proposal of the decided sequence is left to the caller")
	})

	t.Run("nothing to compare with", func(t *testing.T) {
		ifp := &InFlightData{KeepEvidence: true}
		ifp.StoreProposalAt(low+1, proposalOfView(1, low+1))
		ifp.StoreProposalAt(low+2, proposalOfView(1, low+2))
		// The node holds nothing for the decided sequence, and the decided proposal is of the same view.
		require.Empty(t, ifp.forgetStale(low, proposalOfView(1, low)))
		require.Equal(t, []uint64{low + 1, low + 2}, sequences(ifp))
		// What is at or below the decided sequence is not its business.
		require.Empty(t, ifp.forgetStale(low+2, proposalOfView(5, low+2)))
		require.Equal(t, []uint64{low + 1, low + 2}, sequences(ifp))
	})

	t.Run("depth of one", func(t *testing.T) {
		ifp := &InFlightData{}
		ifp.StoreProposalAt(low+1, proposalOfView(0, low+1))
		require.Empty(t, ifp.forgetStale(low, proposalOfView(3, low)))
		require.Equal(t, []uint64{low + 1}, sequences(ifp))

		var none *InFlightData
		require.Empty(t, none.forgetStale(low, proposalOfView(3, low)))
	})
}

// TestControllerForgetsStaleInFlightOnDecision checks that a delivery drops the proposals of an earlier view
// that the node still held above the delivered one.
func TestControllerForgetsStaleInFlightOnDecision(t *testing.T) {
	low := windowLow
	for _, depth := range []uint64{2, 1} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			c, _ := newWindowController(1, depth, &fakeProposerBuilder{phase: COMMITTED})
			c.InFlight = &InFlightData{KeepEvidence: depth > 1}
			decided := proposalOfView(1, low)
			c.InFlight.StoreProposalAt(low, decided)
			c.InFlight.StoreProposalAt(low+1, proposalOfView(0, low+1))

			c.forgetStaleInFlight(decided)
			_, held := preparedAt(c.InFlight, low+1)
			require.Equal(t, depth == 1, held)
		})
	}
}

// refusingVerifier does not accept any proposal.
type refusingVerifier struct {
	fakeVerifier
	verified int
}

func (r *refusingVerifier) VerifyProposal(types.Proposal) ([]types.RequestInfo, error) {
	r.verified++
	return nil, errors.New("the proposal does not follow the last decision")
}

// TestViewChangerVerifiesCarriedProposal checks that with a depth above one a node does not commit a proposal
// of a view change's prefix that does not verify against its last decision, and that with a depth of one the
// proposal is committed without being verified again.
func TestViewChangerVerifiesCarriedProposal(t *testing.T) {
	carried := prePrepareMsg(windowLow, windowProposal(windowLow, windowDecisionsFor(windowLow))).GetPrePrepare().GetProposal()
	for _, tc := range []struct {
		depth    uint64
		verifier *refusingVerifier
		follows  bool
		verified int
	}{
		{depth: 2, verifier: &refusingVerifier{}, follows: false, verified: 1},
		{depth: 1, verifier: &refusingVerifier{}, follows: true, verified: 0},
	} {
		vc := &ViewChanger{SelfID: 2, Logger: zap.NewNop().Sugar(), Verifier: tc.verifier, PipelineDepth: tc.depth}
		require.Equal(t, tc.follows, vc.followsLastDecision(carried), "depth %d", tc.depth)
		require.Equal(t, tc.verified, tc.verifier.verified, "depth %d", tc.depth)
	}
	accepting := &ViewChanger{SelfID: 2, Logger: zap.NewNop().Sugar(), Verifier: fakeVerifier{}, PipelineDepth: 2}
	require.True(t, accepting.followsLastDecision(carried))
}

// TestProposerDropsRestoredOfEarlierView covers a node that restarts in a later view than the one its WAL
// ends in (it moved there by a sync): with a depth above one the restored proposals are not continued in
// the later view, and stay in the in-flight data for the next view change.
func TestProposerDropsRestoredOfEarlierView(t *testing.T) {
	low := windowLow
	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1))
	wal := func() [][]byte {
		var entries [][]byte
		for _, r := range []*protos.ProposedRecord{proposedRecordFor(low, first), proposedRecordFor(low+1, second)} {
			entries = append(entries, MarshalOrPanic(&protos.SavedMessage{Content: &protos.SavedMessage_ProposedRecord{ProposedRecord: r}}))
		}
		return entries
	}

	for _, tc := range []struct {
		name     string
		depth    uint64
		view     uint64
		restored int
		phase    Phase
	}{
		{name: "the view of the WAL", depth: 2, view: windowView, restored: 2, phase: PROPOSED},
		{name: "a later view", depth: 2, view: windowView + 1, restored: 0, phase: COMMITTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pm, state := newEvidenceProposalMaker(tc.depth)
			state.Entries = wal()
			proposer, phase := pm.NewProposer(windowLeader, low, tc.view, windowDecisions, windowQuorum)
			v := proposer.(*View)
			require.Equal(t, tc.phase, phase)
			require.Len(t, v.restored, tc.restored)
			require.Equal(t, tc.view, v.Number)
			require.Equal(t, low, v.ProposalSequence)
			// Either way the proposals are what this node reports to a view change.
			_, held := preparedAt(pm.InFlight, low)
			require.True(t, held)
			_, held = preparedAt(pm.InFlight, low+1)
			require.True(t, held)
		})
	}
}
