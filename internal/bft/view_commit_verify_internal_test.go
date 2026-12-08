// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

// These tests cover how many commit signatures a slot verifies: as many as it lacks for the quorum, one
// more for every one that fails, and none once the view ended. They step the view by hand, as its loop
// would, to see every verification that is started.

// commitSigVerifier counts the commit signatures it is asked to verify and fails the ones of the given signers.
type commitSigVerifier struct {
	fakeVerifier
	calls   atomic.Int32
	invalid map[uint64]bool
	hold    chan struct{} // when set, a verification waits until it is closed
}

func (c *commitSigVerifier) VerifyConsenterSig(sig types.Signature, _ types.Proposal) ([]byte, error) {
	c.calls.Add(1)
	if c.hold != nil {
		<-c.hold
	}
	if c.invalid[sig.ID] {
		return nil, errors.New("bad signature")
	}
	return nil, nil
}

type commitVerifyFixture struct {
	*windowFixture
	verifier *commitSigVerifier
	digest   string
}

// newCommitVerifyView returns follower 2 of a cluster of n nodes, stepped by hand, with the pre-prepare of
// the lowest sequence received but not processed yet.
func newCommitVerifyView(n uint64, quorum int, invalid ...uint64) *commitVerifyFixture {
	f := &commitVerifyFixture{windowFixture: newWindowView(2, 1), verifier: &commitSigVerifier{invalid: map[uint64]bool{}}}
	for _, signer := range invalid {
		f.verifier.invalid[signer] = true
	}
	v := f.view
	v.N, v.Quorum, v.NodesList = n, quorum, nil
	for id := uint64(1); id <= n; id++ {
		v.NodesList = append(v.NodesList, id)
	}
	v.Verifier = f.verifier
	v.setup()

	proposal := windowProposal(windowLow, windowDecisionsFor(windowLow))
	f.digest = proposal.Digest()
	v.processMsg(windowLeader, prePrepareMsg(windowLow, proposal))
	return f
}

func (f *commitVerifyFixture) commits(senders ...uint64) {
	for _, sender := range senders {
		f.view.processMsg(sender, commitMsg(windowLow, f.digest, sender, false))
	}
	f.view.doPhase()
}

func (f *commitVerifyFixture) prepares(senders ...uint64) {
	for _, sender := range senders {
		f.view.processMsg(sender, prepareMsg(windowLow, f.digest, false))
	}
	f.view.doPhase()
}

// results takes the given number of verification results the way the view's loop does.
func (f *commitVerifyFixture) results(t *testing.T, count int) {
	t.Helper()
	for range count {
		select {
		case vs := <-f.view.verifiedSigs:
			f.view.acceptVerifiedSig(vs)
			f.view.doPhase()
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for a verification result")
		}
	}
}

func (f *commitVerifyFixture) noDecision(t *testing.T) {
	t.Helper()
	require.Empty(t, f.decider.decisions)
	require.Equal(t, windowLow, f.view.ProposalSequence)
}

func signersOf(signatures []types.Signature) []uint64 {
	ids := make([]uint64, 0, len(signatures))
	for _, sig := range signatures {
		ids = append(ids, sig.ID)
	}
	return ids
}

// TestViewVerifiesOnlyTheCommitsItNeeds has every other node's commit queued before the slot is prepared:
// of the six, the four the quorum lacks are verified and the other two never are.
func TestViewVerifiesOnlyTheCommitsItNeeds(t *testing.T) {
	f := newCommitVerifyView(7, 5)
	slot := f.view.slots[windowLow]

	f.commits(1, 3, 4, 5, 6, 7)
	require.Zero(t, f.verifier.calls.Load(), "a commit was verified before the slot was prepared")

	f.prepares(1, 3, 4, 5)
	require.Equal(t, slotPrepared, slot.phase)
	require.Equal(t, 4, slot.verifying)
	require.Len(t, slot.commits.votes, 2)

	f.results(t, 4)
	decision := f.decider.next(t, "the decision")
	require.ElementsMatch(t, []uint64{1, 3, 4, 5, 2}, signersOf(decision.signatures))
	require.Equal(t, int32(4), f.verifier.calls.Load())
	require.Empty(t, f.view.verifiedSigs)
}

// TestViewReplacesAnInvalidCommit makes sure a commit whose signature does not verify is replaced by the
// next one that is queued, so that the quorum is still reached.
func TestViewReplacesAnInvalidCommit(t *testing.T) {
	f := newCommitVerifyView(4, 3, 1)
	slot := f.view.slots[windowLow]

	f.commits(1, 3, 4)
	f.prepares(1, 3)
	require.Equal(t, 2, slot.verifying)
	require.Len(t, slot.commits.votes, 1)

	f.results(t, 2) // one valid, one not: the third commit is taken
	f.noDecision(t)
	require.Equal(t, 1, slot.verifying)
	require.Empty(t, slot.commits.votes)

	f.results(t, 1)
	decision := f.decider.next(t, "the decision")
	require.ElementsMatch(t, []uint64{3, 4, 2}, signersOf(decision.signatures))
	require.Equal(t, int32(3), f.verifier.calls.Load())
	require.Equal(t, 1, f.logs.count("Couldn't verify 1's signature"))
}

// TestViewTakesALateCommitAfterAnInvalidOne makes sure a slot left one signature short by an invalid commit,
// with nothing queued, verifies the commit that arrives later.
func TestViewTakesALateCommitAfterAnInvalidOne(t *testing.T) {
	f := newCommitVerifyView(4, 3, 1)
	slot := f.view.slots[windowLow]

	f.commits(1, 3)
	f.prepares(1, 3)
	f.results(t, 2)
	f.noDecision(t)
	require.Zero(t, slot.verifying)
	require.Len(t, slot.signatures, 1)

	f.commits(4)
	require.Equal(t, 1, slot.verifying)
	f.results(t, 1)
	decision := f.decider.next(t, "the decision")
	require.ElementsMatch(t, []uint64{3, 4, 2}, signersOf(decision.signatures))
	require.Equal(t, int32(3), f.verifier.calls.Load())
}

// TestViewSkipsACommitOfAnotherDigest makes sure a commit for another digest is dropped without being
// verified and without taking the place of a commit that counts.
func TestViewSkipsACommitOfAnotherDigest(t *testing.T) {
	f := newCommitVerifyView(4, 3)
	slot := f.view.slots[windowLow]

	f.view.processMsg(1, commitMsg(windowLow, "another digest", 1, false))
	f.commits(3, 4)
	f.prepares(1, 3)
	require.Equal(t, 2, slot.verifying)

	f.results(t, 2)
	decision := f.decider.next(t, "the decision")
	require.ElementsMatch(t, []uint64{3, 4, 2}, signersOf(decision.signatures))
	require.Equal(t, int32(2), f.verifier.calls.Load())
	require.Equal(t, 1, f.logs.count("Got wrong digest at processCommits"))
}

// TestViewIgnoresResultOfAnotherSlot makes sure a result that does not come from the collector of the slot
// neither adds a signature nor frees a verification.
func TestViewIgnoresResultOfAnotherSlot(t *testing.T) {
	f := newCommitVerifyView(4, 3)
	slot := f.view.slots[windowLow]

	f.commits(3)
	f.prepares(1, 3)
	require.Equal(t, 1, slot.verifying)

	f.view.acceptVerifiedSig(verifiedSig{seq: windowLow, from: &voteVerifier{}, sig: types.Signature{ID: 4}, valid: true})
	require.Equal(t, 1, slot.verifying)
	require.Empty(t, slot.signatures)
}

// TestCommitVerificationEndsWithTheView makes sure a verification that is running when the view ends does
// not wait for a view that no longer collects its result, and that one started afterwards verifies nothing.
func TestCommitVerificationEndsWithTheView(t *testing.T) {
	f := newCommitVerifyView(4, 3)
	f.prepares(1, 3)
	collector := f.view.slots[windowLow].sigCollector
	require.NotNil(t, collector)
	f.view.verifiedSigs = make(chan verifiedSig) // nobody reads it
	f.verifier.hold = make(chan struct{})

	finished := func(commit *protos.Message) chan struct{} {
		done := make(chan struct{})
		go func() {
			collector.verifyVote(commit)
			close(done)
		}()
		return done
	}
	wait := func(done chan struct{}, what string) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not return", what)
		}
	}

	running := finished(commitMsg(windowLow, f.digest, 3, false))
	require.Eventually(t, func() bool { return f.verifier.calls.Load() == 1 }, 10*time.Second, time.Millisecond)

	f.view.stop()
	close(f.verifier.hold)
	wait(running, "the verification that was running when the view ended")

	wait(finished(commitMsg(windowLow, f.digest, 4, false)), "the verification started after the view ended")
	require.Equal(t, int32(1), f.verifier.calls.Load())
}
