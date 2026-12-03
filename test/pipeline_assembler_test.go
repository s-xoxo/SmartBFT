// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestAssemblerCutsBatch runs an assembler that puts only a part of the batch it is given in the proposal: a
// request of the solo client goes in a proposal of its own. The leader is given the batch (a, solo, b) and
// proposes (a), then (solo), then (b). What the assembler left out of a proposal is batched again right
// away: it is not held back until the next view, with a depth of one and with a pipeline.
func TestAssemblerCutsBatch(t *testing.T) {
	t.Parallel()
	for _, depth := range []uint64{1, 2} {
		t.Run(fmt.Sprintf("depth %d", depth), func(t *testing.T) {
			t.Parallel()
			c := newWindowCluster(t, depth, func(n *App) {
				n.soloClient = "solo"
				n.Consensus.Config.RequestBatchMaxCount = 3
				n.Consensus.Config.RequestBatchMaxInterval = 500 * time.Millisecond
			})
			defer c.network.Shutdown()

			c.nodes[0].Submit(Request{ID: "a", ClientID: "alice"})
			c.nodes[0].Submit(Request{ID: "solo", ClientID: "solo"})
			c.nodes[0].Submit(Request{ID: "b", ClientID: "alice"})

			records := c.collect(3)
			requireIdenticalInOrder(t, records, 1)
			for i, id := range []string{"a", "solo", "b"} {
				require.Len(t, records[0][i].Batch.Requests, 1)
				require.Equal(t, id, requestFromBytes(records[0][i].Batch.Requests[0]).ID)
			}
			for id := uint64(1); id <= 4; id++ {
				require.Zero(t, c.logs.count(id, "Starting view with number 1"), "node %d changed the view", id)
			}
		})
	}
}
