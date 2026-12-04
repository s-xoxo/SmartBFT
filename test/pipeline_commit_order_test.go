// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// commitLedger records, per sequence and digest, the nodes whose commit signature was seen on the network.
type commitLedger struct {
	mu      sync.Mutex
	signers map[uint64]map[string]map[uint64]struct{}
}

func (l *commitLedger) record(commit *smartbftprotos.Commit) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.signers == nil {
		l.signers = make(map[uint64]map[string]map[uint64]struct{})
	}
	if l.signers[commit.GetSeq()] == nil {
		l.signers[commit.GetSeq()] = make(map[string]map[uint64]struct{})
	}
	if l.signers[commit.GetSeq()][commit.GetDigest()] == nil {
		l.signers[commit.GetSeq()][commit.GetDigest()] = make(map[uint64]struct{})
	}
	l.signers[commit.GetSeq()][commit.GetDigest()][commit.GetSignature().GetSigner()] = struct{}{}
}

// certified returns the digests of the sequence that gathered the commit signatures of a quorum of nodes.
func (l *commitLedger) certified(seq uint64, quorum int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var digests []string
	for digest, signers := range l.signers[seq] {
		if len(signers) >= quorum {
			digests = append(digests, digest)
		}
	}
	return digests
}

// TestCommitQuorumIsNotDiscardedByViewChange covers the order of commit signatures across a view change. The
// prepares of sequence 1 are lost while those of sequence 2 arrive, so sequence 2 has a prepare quorum
// everywhere and sequence 1 has none. A view change then finds sequence 1 undecided and discards both, and the
// new view decides other proposals for them. No sequence may end up with two proposals that each hold the
// commit signatures of a quorum: a node signs the commit of sequence 2 only once sequence 1 is prepared.
func TestCommitQuorumIsNotDiscardedByViewChange(t *testing.T) {
	const quorum = 3
	var (
		ledger       commitLedger
		lostPrepares atomic.Bool
		prepares     atomic.Int32
	)
	c := newViewChangeCluster(t, nil, func(_ *App, msg *smartbftprotos.Message) bool {
		if commit := msg.GetCommit(); commit != nil {
			ledger.record(commit)
		}
		if prepare := msg.GetPrepare(); prepare != nil && prepare.GetView() == 0 {
			if prepare.GetSeq() == 2 {
				prepares.Add(1)
			}
			return prepare.GetSeq() == 1 && lostPrepares.Load()
		}
		return false
	})
	defer c.shutdown()

	lostPrepares.Store(true)
	c.submitTo(1, 2)
	// Every node received the prepares of sequence 2 from the three followers; give the commits time to travel.
	require.Eventually(t, func() bool { return prepares.Load() >= 9 }, 30*time.Second, 10*time.Millisecond)
	time.Sleep(time.Second)
	assert.Empty(t, ledger.certified(2, quorum), "a quorum signed the commit of sequence 2 while sequence 1 was not prepared")
	for n := uint64(1); n <= 4; n++ {
		require.Zero(t, c.logs.count(n, "Deciding on seq"), "node %d decided", n)
	}

	// The leader goes away: it sends its open pre-prepares again at the heartbeat period, which the followers
	// take as a sign of life, so silencing its heartbeats alone would not replace it.
	lostPrepares.Store(false)
	c.nodes[0].Disconnect()
	for n := uint64(2); n <= 4; n++ {
		c.logs.waitFor(t, n, "Starting view with number 1, sequence 1")
	}
	c.submitTo(2, 2)
	requireIdenticalInOrder(t, c.collectFrom([]int{2, 3, 4}, 2, 60*time.Second), 1)

	for seq := uint64(1); seq <= 2; seq++ {
		certified := ledger.certified(seq, quorum)
		require.Len(t, certified, 1, "sequence %d has %d proposals with a quorum of commit signatures", seq, len(certified))
	}
}
