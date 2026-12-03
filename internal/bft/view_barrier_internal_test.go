// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// These tests cover the barrier rules of the view (api.PipelineBarrier) with a depth above one: a barrier is
// processed only as the lowest undelivered sequence, and nothing above it is processed before it is
// delivered. The view broadcasts in the order it processes, so the order of the broadcasts is what the
// tests check. With a depth of one, or without a barrier detector, nothing changes and nothing is asked.

// payloadBarrier makes the proposals whose payload starts with the given byte barriers, counting how often it is asked.
type payloadBarrier struct {
	payload byte
	calls   atomic.Int32
}

func (b *payloadBarrier) IsBarrier(proposal types.Proposal) bool {
	b.calls.Add(1)
	return len(proposal.Payload) > 0 && proposal.Payload[0] == b.payload
}

func TestViewFollowerProcessesBarrierAlone(t *testing.T) {
	f := newWindowView(2, 3)
	v := f.view
	low := windowLow
	barrier := &payloadBarrier{payload: byte(low + 1)}
	v.Barrier = barrier
	v.Start()
	defer v.Abort()

	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1)) // the barrier
	third := windowProposal(low+2, windowDecisionsFor(low+2))
	for i, p := range []types.Proposal{first, second, third} {
		v.HandleMessage(windowLeader, prePrepareMsg(low+uint64(i), p))
	}

	// Only the sequence below the barrier is processed. The next broadcast is its commit: a prepare of the
	// barrier before it would fail prepareAndCommit.
	prepare := f.comm.nextBroadcast(t, "the prepare of the first sequence")
	require.Equal(t, low, prepare.GetPrepare().GetSeq())
	f.prepareAndCommit(t, low, first.Digest(), windowLeader, 3)
	f.decider.next(t, "the first decision")

	// The barrier is the lowest sequence now and is processed; the sequence above it still waits.
	prepare = f.comm.nextBroadcast(t, "the prepare of the barrier")
	require.Equal(t, low+1, prepare.GetPrepare().GetSeq())
	f.prepareAndCommit(t, low+1, second.Digest(), windowLeader, 3)
	f.decider.next(t, "the decision of the barrier")

	prepare = f.comm.nextBroadcast(t, "the prepare of the sequence above the barrier")
	require.Equal(t, low+2, prepare.GetPrepare().GetSeq())
	f.prepareAndCommit(t, low+2, third.Digest(), windowLeader, 3)
	f.decider.next(t, "the third decision")

	require.Equal(t, []uint64{low, low + 1, low + 2}, f.state.savedSequences())
	// Each of the three was the lowest open sequence when it was recorded, as with a depth of one.
	require.Equal(t, []bool{true, true, true}, f.state.truncateFlags())
	require.Equal(t, int32(3), barrier.calls.Load(), "the application is asked once per sequence")
}

func TestViewLeaderHoldsBarrierUntilLowest(t *testing.T) {
	f := newWindowView(windowLeader, 3)
	v := f.view
	low := windowLow
	v.Barrier = &payloadBarrier{payload: byte(low + 1)}
	tick := make(chan time.Time)
	v.resendTick = tick
	v.PrePrepareResendInterval = time.Hour // the injected channel is used instead of a ticker
	v.Start()
	defer v.Abort()

	first := windowProposal(low, windowDecisionsFor(low))
	second := windowProposal(low+1, windowDecisionsFor(low+1)) // the barrier
	third := windowProposal(low+2, windowDecisionsFor(low+2))
	v.Propose(first)
	v.Propose(second)
	v.Propose(third)
	require.Equal(t, uint64(3), v.inFlightCount())

	// The leader broadcasts the first sequence only; the barrier and the sequence above it are kept, neither
	// recorded nor broadcast, and the resend leaves them out.
	firstPrePrepare := f.comm.nextBroadcast(t, "the first pre-prepare")
	require.Equal(t, low, firstPrePrepare.GetPrePrepare().GetSeq())
	firstPrepare := f.comm.nextBroadcast(t, "the first prepare")
	require.Equal(t, low, firstPrepare.GetPrepare().GetSeq())
	tick <- time.Now()
	require.True(t, proto.Equal(firstPrePrepare, f.comm.nextBroadcast(t, "the resent first pre-prepare")))
	require.True(t, proto.Equal(firstPrepare, f.comm.nextBroadcast(t, "the resent first prepare")))
	tick <- time.Now()
	require.True(t, proto.Equal(firstPrePrepare, f.comm.nextBroadcast(t, "the resent first pre-prepare")))
	require.True(t, proto.Equal(firstPrepare, f.comm.nextBroadcast(t, "the resent first prepare")))
	require.Equal(t, []uint64{low}, f.state.savedSequences())

	f.prepareAndCommit(t, low, first.Digest(), 2, 3)
	f.decider.next(t, "the first decision")

	// The barrier is broadcast once it is the lowest sequence, alone.
	prePrepare := f.comm.nextBroadcast(t, "the pre-prepare of the barrier")
	require.True(t, proto.Equal(prePrepareMsg(low+1, second), prePrepare), "got %s", MsgToString(prePrepare))
	require.Equal(t, low+1, f.comm.nextBroadcast(t, "the prepare of the barrier").GetPrepare().GetSeq())
	f.prepareAndCommit(t, low+1, second.Digest(), 2, 3)
	f.decider.next(t, "the decision of the barrier")

	prePrepare = f.comm.nextBroadcast(t, "the pre-prepare above the barrier")
	require.True(t, proto.Equal(prePrepareMsg(low+2, third), prePrepare), "got %s", MsgToString(prePrepare))
	require.Equal(t, low+2, f.comm.nextBroadcast(t, "the prepare above the barrier").GetPrepare().GetSeq())
	require.Equal(t, []uint64{low, low + 1, low + 2}, f.state.savedSequences())
}

func TestViewRestoredBarrierHoldsTheWindow(t *testing.T) {
	f := newWindowView(windowLeader, 3)
	v := f.view
	low := windowLow
	v.Barrier = &payloadBarrier{payload: byte(low)}

	restored := windowProposal(low, windowDecisionsFor(low)) // the barrier
	v.restored = []*restoredSlot{restoredSlotFor(low, restored, false)}
	v.Phase = PROPOSED
	v.Start()
	defer v.Abort()

	require.True(t, v.BarrierRestored())
	require.Equal(t, low, f.comm.nextBroadcast(t, "the prepare of the restored barrier").GetPrepare().GetSeq())

	// A proposal above the restored barrier is kept until the barrier is delivered.
	next := windowProposal(low+1, windowDecisionsFor(low+1))
	v.Propose(next)
	f.prepareAndCommit(t, low, restored.Digest(), 2, 3)
	f.decider.next(t, "the decision of the barrier")
	prePrepare := f.comm.nextBroadcast(t, "the pre-prepare above the barrier")
	require.True(t, proto.Equal(prePrepareMsg(low+1, next), prePrepare), "got %s", MsgToString(prePrepare))
}

func TestViewBarrierIgnoredWithDepthOne(t *testing.T) {
	f := newWindowView(windowLeader, 1)
	v := f.view
	low := windowLow
	barrier := &payloadBarrier{payload: byte(low)}
	v.Barrier = barrier

	restored := windowProposal(low, windowDecisionsFor(low))
	v.restored = []*restoredSlot{restoredSlotFor(low, restored, false)}
	v.Phase = PROPOSED
	v.Start()
	defer v.Abort()

	require.False(t, v.BarrierRestored())
	require.Equal(t, low, f.comm.nextBroadcast(t, "the prepare of the restored sequence").GetPrepare().GetSeq())
	f.prepareAndCommit(t, low, restored.Digest(), 2, 3)
	f.decider.next(t, "the decision")

	next := windowProposal(low+1, windowDecisionsFor(low+1))
	v.Propose(next)
	require.NotNil(t, f.comm.nextBroadcast(t, "the next pre-prepare").GetPrePrepare())
	require.NotNil(t, f.comm.nextBroadcast(t, "the next prepare").GetPrepare())
	require.Zero(t, barrier.calls.Load(), "a sequential view never asks whether a proposal is a barrier")
}
