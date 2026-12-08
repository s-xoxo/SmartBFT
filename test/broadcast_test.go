// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
)

// broadcastingNode is the Comm of a node that sends a broadcast in one call (api.ConsensusBroadcaster).
type broadcastingNode struct {
	*Node
	broadcasts atomic.Int64
}

func (b *broadcastingNode) SendConsensusToAll(targetIDs []uint64, m *smartbftprotos.Message) {
	b.broadcasts.Add(1)
	for _, targetID := range targetIDs {
		b.SendConsensus(targetID, m)
	}
}

// TestBroadcastInOneCall runs a cluster whose nodes are given every broadcast in one call, with a depth of
// one and above it, and makes sure the nodes decide the same proposals as with one call per node.
func TestBroadcastInOneCall(t *testing.T) {
	t.Parallel()
	for _, depth := range []uint64{1, 4} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			t.Parallel()
			network := NewNetwork()
			defer network.Shutdown()

			testDir := t.TempDir()

			config := fastConfig
			config.SyncOnStart = true
			config.PipelineDepthMax = depth
			config.RequestBatchMaxCount = 1

			numberOfNodes := 4
			nodes := make([]*App, 0)
			comms := make([]*broadcastingNode, 0)
			for i := 1; i <= numberOfNodes; i++ {
				n := newNodeWithConfig(uint64(i), network, t.Name(), testDir, config)
				comm := &broadcastingNode{Node: n.Node}
				n.Consensus.Comm = comm
				nodes = append(nodes, n)
				comms = append(comms, comm)
			}
			startNodes(nodes, network)

			const requests = 12
			for i := 1; i <= requests; i++ {
				nodes[0].Submit(Request{ID: strconv.Itoa(i), ClientID: "alice"})
			}

			for range requests {
				data := make([]*AppRecord, 0)
				for i := range numberOfNodes {
					data = append(data, <-nodes[i].Delivered)
				}
				for i := range numberOfNodes - 1 {
					require.Equal(t, data[i], data[i+1])
				}
			}

			for i, comm := range comms {
				require.Positive(t, comm.broadcasts.Load(), "node %d broadcast nothing in one call", i+1)
			}
		})
	}
}
