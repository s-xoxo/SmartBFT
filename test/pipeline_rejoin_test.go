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

// rejoinCluster is a window cluster of depth 4 in which node 4 fell behind and is synchronizing: it lost the
// messages of the first sequences, so it synchronized, and its synchronization, which read those decisions,
// does not return before release is closed. What the other nodes decide meanwhile is what a node finds itself
// behind by when its synchronization returns.
func newRejoinCluster(t *testing.T, missed int) (c *windowCluster, release chan struct{}, syncsBefore int) {
	t.Helper()
	var lose atomic.Bool
	lose.Store(true)
	c = newWindowCluster(t, 4, func(n *App) {
		if n.ID != 4 {
			return
		}
		n.LoseMessages(func(m *smartbftprotos.Message) bool {
			return lose.Load() && (m.GetPrePrepare() != nil || m.GetPrepare() != nil || m.GetCommit() != nil)
		})
	})
	syncsBefore = c.logs.count(4, "Synchronizer returned")
	release = make(chan struct{})
	c.nodes[3].DelaySync(release)

	c.submit(missed)
	c.collectFrom([]int{1, 2, 3}, missed, time.Minute)
	// Node 4 learns from the leader's heartbeats that it is behind and synchronizes.
	c.collectFrom([]int{4}, missed, time.Minute)
	lose.Store(false)
	return c, release, syncsBefore
}

// A node whose synchronization returns while the others kept deciding continues from the sequence it
// synchronized to: the pre-prepares and votes of the sequences that follow arrived while it had no view to
// take them, and its next view finds them in the backlog. Without the backlog that view waits for a
// pre-prepare that was sent before it started, and the node synchronizes again, for as long as the others keep
// deciding.
func TestPipelineFollowerRejoinsAfterSync(t *testing.T) {
	t.Parallel()
	const (
		missed   = 8
		meantime = 40 // more than the sequences a view accepts (16), fewer than the backlog holds (64)
		after    = 8
	)
	c, release, syncsBefore := newRejoinCluster(t, missed)
	defer c.network.Shutdown()

	c.submit(meantime)
	c.collectFrom([]int{1, 2, 3}, meantime, time.Minute)
	close(release)
	c.collectFrom([]int{4}, meantime, time.Minute)
	require.Equal(t, syncsBefore+1, c.logs.count(4, "Synchronizer returned"),
		"node 4 must decide what was decided during its synchronization without synchronizing again")

	// Node 4 is a follower like the others again.
	c.submit(after)
	c.collect(after)
	records := make([][]*AppRecord, len(c.nodes))
	for i := range c.nodes {
		records[i] = c.deliveredSoFar(i + 1)
		require.Len(t, records[i], missed+meantime+after)
	}
	requireIdenticalInOrder(t, records, 1)
	require.Equal(t, syncsBefore+1, c.logs.count(4, "Synchronizer returned"))
	require.Zero(t, c.logs.count(4, "dropping message"), "node 4 dropped a pre-prepare")
}

// When the others decided more than the backlog holds, the lowest sequences are gone from it, and the node
// synchronizes again, as it does without a backlog.
func TestPipelineFollowerTooFarBehindSyncsAgain(t *testing.T) {
	t.Parallel()
	const (
		missed   = 8
		meantime = 80 // more than the backlog holds (64)
		after    = 8
	)
	c, release, syncsBefore := newRejoinCluster(t, missed)
	defer c.network.Shutdown()

	c.submit(meantime)
	c.collectFrom([]int{1, 2, 3}, meantime, time.Minute)
	close(release)
	c.collectFrom([]int{4}, meantime, time.Minute)
	// The decisions reach node 4 from the synchronization itself, before it returns.
	require.Eventually(t, func() bool { return c.logs.count(4, "Synchronizer returned") > syncsBefore+1 },
		time.Minute, 10*time.Millisecond, "node 4 can only synchronize again")

	c.submit(after)
	c.collect(after)
	records := make([][]*AppRecord, len(c.nodes))
	for i := range c.nodes {
		records[i] = c.deliveredSoFar(i + 1)
		require.Len(t, records[i], missed+meantime+after)
	}
	requireIdenticalInOrder(t, records, 1)
}
