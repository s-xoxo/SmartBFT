// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"testing"

	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

// These tests cover the two ways the controller broadcasts a message: one SendConsensus per node, or one
// SendConsensusToAll for a Comm that implements api.ConsensusBroadcaster. Both reach the same nodes.

// perNodeComm is a Comm that only sends to one node at a time.
type perNodeComm struct {
	targets  []uint64
	messages []*protos.Message
}

func (c *perNodeComm) SendConsensus(targetID uint64, m *protos.Message) {
	c.targets = append(c.targets, targetID)
	c.messages = append(c.messages, m)
}

func (*perNodeComm) SendTransaction(uint64, []byte) {}

func (*perNodeComm) Nodes() []uint64 { return []uint64{1, 2, 3, 4} }

// broadcastComm is a Comm that implements api.ConsensusBroadcaster as well.
type broadcastComm struct {
	perNodeComm
	broadcasts [][]uint64
}

func (c *broadcastComm) SendConsensusToAll(targetIDs []uint64, m *protos.Message) {
	c.broadcasts = append(c.broadcasts, append([]uint64(nil), targetIDs...))
	c.messages = append(c.messages, m)
}

type heartbeatCounter struct {
	fakeLeaderMonitor
	sent int
}

func (h *heartbeatCounter) HeartbeatWasSent() { h.sent++ }

func TestControllerBroadcast(t *testing.T) {
	viewChange := &protos.Message{Content: &protos.Message_ViewChange{ViewChange: &protos.ViewChange{NextView: 1}}}
	prepare := prepareMsg(1, "digest", false)

	for _, id := range []uint64{1, 3} { // node 1 leads view 0, node 3 follows
		others := []uint64{1, 2, 3, 4}
		others = append(others[:id-1], others[id:]...)

		t.Run("one call per node", func(t *testing.T) {
			c, _ := newWindowController(id, 1, &fakeProposerBuilder{})
			comm, monitor := &perNodeComm{}, &heartbeatCounter{}
			c.Comm, c.LeaderMonitor = comm, monitor

			c.BroadcastConsensus(viewChange)
			require.Equal(t, others, comm.targets)
			for _, m := range comm.messages {
				require.Same(t, viewChange, m)
			}
			require.Zero(t, monitor.sent)

			c.BroadcastConsensus(prepare)
			require.Equal(t, append(others, others...), comm.targets)
			require.Equal(t, id == 1, monitor.sent == 1, "only the leader counts a view message as a heartbeat")
		})

		t.Run("one call for all nodes", func(t *testing.T) {
			c, _ := newWindowController(id, 1, &fakeProposerBuilder{})
			comm, monitor := &broadcastComm{}, &heartbeatCounter{}
			c.Comm, c.LeaderMonitor = comm, monitor

			c.BroadcastConsensus(viewChange)
			require.Equal(t, [][]uint64{others}, comm.broadcasts)
			require.Len(t, comm.messages, 1)
			require.Same(t, viewChange, comm.messages[0])
			require.Empty(t, comm.targets, "a broadcaster is not called for every node as well")
			require.Zero(t, monitor.sent)

			c.BroadcastConsensus(prepare)
			require.Equal(t, [][]uint64{others, others}, comm.broadcasts)
			require.Empty(t, comm.targets)
			require.Equal(t, id == 1, monitor.sent == 1, "only the leader counts a view message as a heartbeat")
		})
	}
}
