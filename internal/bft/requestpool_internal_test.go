// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"strconv"
	"testing"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// idInspector takes the request itself as its ID.
type idInspector struct{}

func (idInspector) RequestID(req []byte) types.RequestInfo {
	return types.RequestInfo{ID: string(req), ClientID: "client"}
}

func newProcessedMemoryPool(t *testing.T, memory time.Duration) *Pool {
	pool := NewPool(zap.NewNop().Sugar(), idInspector{}, nil, PoolOptions{
		QueueSize:       10 * defaultSizeOfDelElements,
		ProcessedMemory: memory,
	}, make(chan struct{}, 1))
	t.Cleanup(pool.Close)

	return pool
}

// process passes requests [from, to) through the pool: each one is submitted and then removed, as a decided one is.
func process(t *testing.T, pool *Pool, from, to int) {
	for i := from; i < to; i++ {
		req := []byte(strconv.Itoa(i))
		require.NoError(t, pool.Submit(req))
		require.NoError(t, pool.RemoveRequest(idInspector{}.RequestID(req)))
	}
}

// ageProcessed makes the pool take the requests it has processed so far as processed that long ago.
func ageProcessed(pool *Pool, age time.Duration) {
	pool.lock.Lock()
	defer pool.lock.Unlock()

	for i := range pool.delSlice {
		pool.delSlice[i].at = pool.delSlice[i].at.Add(-age)
	}
}

func TestPoolProcessedMemoryOffKeepsTheNewest(t *testing.T) {
	// Without a memory the pool is the original one: it remembers the newest defaultSizeOfDelElements requests,
	// so that a copy of an older one, however recently that one was decided, is taken again.
	pool := newProcessedMemoryPool(t, 0)

	process(t, pool, 0, 3*defaultSizeOfDelElements)
	pool.eraseFromDelSlice()

	require.Len(t, pool.delSlice, defaultSizeOfDelElements)
	require.Len(t, pool.delMap, defaultSizeOfDelElements)

	require.NoError(t, pool.Submit([]byte("0")), "the oldest request is forgotten")
	err := pool.Submit([]byte(strconv.Itoa(3*defaultSizeOfDelElements - 1)))
	require.ErrorIs(t, err, ErrReqAlreadyProcessed, "the newest request is remembered")
}

func TestPoolProcessedMemoryKeepsWhatIsRecent(t *testing.T) {
	// With a memory, every request processed within it is remembered, however many there are, so that the copy
	// of it that a node which is behind forwards is refused.
	pool := newProcessedMemoryPool(t, time.Minute)

	process(t, pool, 0, 3*defaultSizeOfDelElements)
	pool.eraseFromDelSlice()

	require.Len(t, pool.delSlice, 3*defaultSizeOfDelElements)
	require.Len(t, pool.delMap, 3*defaultSizeOfDelElements)

	for _, i := range []int{0, defaultSizeOfDelElements, 3*defaultSizeOfDelElements - 1} {
		err := pool.Submit([]byte(strconv.Itoa(i)))
		require.ErrorIs(t, err, ErrReqAlreadyProcessed, "request %d is remembered", i)
	}
}

func TestPoolProcessedMemoryForgetsWhatIsOld(t *testing.T) {
	// What is older than the memory is forgotten, down to the newest defaultSizeOfDelElements and no further.
	pool := newProcessedMemoryPool(t, time.Minute)

	process(t, pool, 0, 2*defaultSizeOfDelElements)
	ageProcessed(pool, 2*time.Minute)
	process(t, pool, 2*defaultSizeOfDelElements, 2*defaultSizeOfDelElements+500)
	pool.eraseFromDelSlice()

	// the 500 recent ones, and the newest of the old ones up to defaultSizeOfDelElements in all
	require.Len(t, pool.delSlice, defaultSizeOfDelElements)
	require.Len(t, pool.delMap, defaultSizeOfDelElements)

	require.NoError(t, pool.Submit([]byte("0")), "an old request is forgotten")
	err := pool.Submit([]byte(strconv.Itoa(2 * defaultSizeOfDelElements)))
	require.ErrorIs(t, err, ErrReqAlreadyProcessed, "a recent request is remembered")

	// when all of them are old, the newest defaultSizeOfDelElements stay, as without a memory
	process(t, pool, 2*defaultSizeOfDelElements+500, 4*defaultSizeOfDelElements)
	ageProcessed(pool, 2*time.Minute)
	pool.eraseFromDelSlice()

	require.Len(t, pool.delSlice, defaultSizeOfDelElements)
	err = pool.Submit([]byte(strconv.Itoa(4*defaultSizeOfDelElements - 1)))
	require.ErrorIs(t, err, ErrReqAlreadyProcessed, "the newest request is remembered")
}
