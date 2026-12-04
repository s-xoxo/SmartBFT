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

func backlogPrePrepare(view, seq uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{View: view, Seq: seq}}}
}

func backlogPrepare(view, seq uint64, digest string) *protos.Message {
	return &protos.Message{Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: view, Seq: seq, Digest: digest}}}
}

func backlogCommit(view, seq uint64) *protos.Message {
	return &protos.Message{Content: &protos.Message_Commit{Commit: &protos.Commit{View: view, Seq: seq}}}
}

func TestMessageBacklogOffAtDepthOne(t *testing.T) {
	require.Nil(t, NewMessageBacklog(0))
	b := NewMessageBacklog(1)
	require.Nil(t, b)

	// A nil backlog keeps nothing and holds nothing.
	b.Add(0, 1, 1, backlogPrePrepare(0, 5))
	b.Advance(0, 5)
	require.Empty(t, b.Messages(0, 5))
}

func TestMessageBacklogHoldsASequence(t *testing.T) {
	const leader = 1
	b := NewMessageBacklog(4)

	// The votes arrive in any order; they are read after the pre-prepare, prepares before commits, by sender.
	commit3, commit2 := backlogCommit(0, 7), backlogCommit(0, 7)
	prepare3, prepare2 := backlogPrepare(0, 7, "a"), backlogPrepare(0, 7, "a")
	prePrepare := backlogPrePrepare(0, 7)
	b.Add(0, leader, 3, commit3)
	b.Add(0, leader, 3, prepare3)
	b.Add(0, leader, leader, prePrepare)
	b.Add(0, leader, 2, prepare2)
	b.Add(0, leader, 2, commit2)

	msgs := b.Messages(0, 7)
	require.Len(t, msgs, 5)
	for i, expected := range []struct {
		sender uint64
		m      *protos.Message
	}{{leader, prePrepare}, {2, prepare2}, {3, prepare3}, {2, commit2}, {3, commit3}} {
		require.Equal(t, expected.sender, msgs[i].sender, "message %d", i)
		require.Same(t, expected.m, msgs[i].Message, "message %d", i)
	}

	require.Empty(t, b.Messages(0, 8), "nothing arrived for the next sequence")
	require.Empty(t, b.Messages(1, 7), "the messages are those of view 0")
}

func TestMessageBacklogOneMessagePerSender(t *testing.T) {
	const leader = 1
	b := NewMessageBacklog(4)

	first := backlogPrePrepare(0, 3)
	b.Add(0, leader, leader, first)
	b.Add(0, leader, leader, backlogPrePrepare(0, 3)) // the leader sends its open pre-prepares again
	b.Add(0, leader, 2, backlogPrePrepare(0, 3))      // only the leader's pre-prepare is kept
	b.Add(0, leader, 2, backlogPrePrepare(0, 4))

	latest := backlogPrepare(0, 3, "b")
	b.Add(0, leader, 2, backlogPrepare(0, 3, "a"))
	b.Add(0, leader, 2, latest)

	msgs := b.Messages(0, 3)
	require.Len(t, msgs, 2)
	require.Same(t, first, msgs[0].Message)
	require.Same(t, latest, msgs[1].Message)
	require.Empty(t, b.Messages(0, 4))
}

func TestMessageBacklogHoldsOneView(t *testing.T) {
	b := NewMessageBacklog(4)

	b.Add(0, 1, 1, backlogPrePrepare(0, 3))
	b.Add(0, 1, 2, backlogPrepare(1, 3, "a")) // a message of another view than the node's
	require.Len(t, b.Messages(0, 3), 1)

	// The node moved to view 1, led by node 2: what was held for view 0 is forgotten.
	b.Add(1, 2, 2, backlogPrePrepare(1, 3))
	require.Empty(t, b.Messages(0, 3))
	require.Len(t, b.Messages(1, 3), 1)
	b.Add(1, 2, 3, backlogCommit(1, 3))
	b.Add(1, 2, 4, backlogCommit(0, 3))
	require.Len(t, b.Messages(1, 3), 2)
	b.Add(1, 2, 1, backlogPrePrepare(0, 4))
	require.Empty(t, b.Messages(0, 4))
	require.Empty(t, b.Messages(1, 4))
}

func TestMessageBacklogWindow(t *testing.T) {
	const (
		leader = 1
		depth  = 4
	)
	size := catchUpDepth(depth)
	b := NewMessageBacklog(depth)

	// The node delivered up to 99: nothing below 100 is kept, and votes are kept up to 100+size-1.
	b.Add(0, leader, leader, backlogPrePrepare(0, 100))
	b.Advance(0, 100)
	b.Add(0, leader, 2, backlogCommit(0, 99))
	b.Add(0, leader, 2, backlogCommit(0, 100))
	b.Add(0, leader, 2, backlogCommit(0, 100+size-1))
	b.Add(0, leader, 2, backlogCommit(0, 100+size))
	require.Empty(t, b.Messages(0, 99))
	require.Len(t, b.Messages(0, 100), 2)
	require.Len(t, b.Messages(0, 100+size-1), 1)
	require.Empty(t, b.Messages(0, 100+size))

	// A pre-prepare of the leader above the window moves it: the newest size sequences are kept.
	b.Add(0, leader, leader, backlogPrePrepare(0, 100+size))
	require.Empty(t, b.Messages(0, 100), "the lowest sequence left the window")
	require.Len(t, b.Messages(0, 100+size-1), 1)
	require.Len(t, b.Messages(0, 100+size), 1)
	b.Add(0, leader, 2, backlogCommit(0, 100))
	require.Empty(t, b.Messages(0, 100))

	// A jump far above the window leaves only the new sequence.
	b.Add(0, leader, leader, backlogPrePrepare(0, 10000))
	require.Empty(t, b.Messages(0, 100+size))
	require.Len(t, b.Messages(0, 10000), 1)

	// Delivering forgets the delivered sequences, and never moves the window down.
	b.Advance(0, 10001)
	require.Empty(t, b.Messages(0, 10000))
	b.Advance(0, 500)
	b.Add(0, leader, 2, backlogCommit(0, 10000))
	require.Empty(t, b.Messages(0, 10000))
}

// The votes of the view after the node's are kept while the node has not installed it, and are messages of that
// view once the node is in it, whether a view tells so when it starts (Advance) or a message of it arrives.
func TestMessageBacklogKeepsVotesOfTheNextView(t *testing.T) {
	for _, tc := range []struct {
		name  string
		enter func(b *MessageBacklog)
		held  int
	}{
		{name: "the view starts", enter: func(b *MessageBacklog) { b.Advance(2, 6) }, held: 3},
		{name: "a message of the view arrives", enter: func(b *MessageBacklog) { b.Add(2, 3, 1, backlogPrepare(2, 6, "a")) }, held: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewMessageBacklog(4)
			b.Add(1, 2, 2, backlogPrePrepare(1, 5))

			// The node is in view 1 and delivered sequence 5.
			prepare3, prepare4, commit4 := backlogPrepare(2, 6, "a"), backlogPrepare(2, 6, "a"), backlogCommit(2, 6)
			b.AddAhead(1, 5, 4, commit4)
			b.AddAhead(1, 5, 4, prepare4)
			b.AddAhead(1, 5, 3, prepare3)
			b.AddAhead(1, 5, 3, backlogPrepare(2, 7, "b"))
			b.AddAhead(1, 5, 3, backlogPrePrepare(2, 6))        // a pre-prepare is not kept
			b.AddAhead(1, 5, 3, backlogPrepare(3, 6, "a"))      // nor a vote of a view further ahead
			b.AddAhead(1, 5, 3, backlogPrepare(1, 6, "a"))      // nor one of the node's view
			b.AddAhead(1, 5, 3, backlogPrepare(2, 4, "a"))      // nor one of a delivered sequence
			b.AddAhead(1, 5, 3, backlogPrepare(2, 5+16*4, "a")) // nor one above what the backlog holds
			require.Empty(t, b.Messages(2, 6), "the node is not in view 2 yet")
			require.Len(t, b.Messages(1, 5), 1, "what is held for the node's view stays")

			tc.enter(b)
			msgs := b.Messages(2, 6)
			require.Len(t, msgs, tc.held)
			require.Same(t, prepare4, msgs[tc.held-2].Message)
			require.Same(t, commit4, msgs[tc.held-1].Message)
			require.Len(t, b.Messages(2, 7), 1)
			require.Empty(t, b.Messages(2, 4))
			require.Empty(t, b.Messages(2, 5+16*4))
			require.Empty(t, b.Messages(1, 5), "the node left view 1")
		})
	}
}

// The votes kept ahead are those of one view: a vote of the view after another one replaces them, and a nil
// backlog keeps none.
func TestMessageBacklogKeepsOneViewAhead(t *testing.T) {
	var none *MessageBacklog
	none.AddAhead(0, 0, 1, backlogPrepare(1, 1, "a"))

	b := NewMessageBacklog(4)
	b.AddAhead(1, 5, 3, backlogPrepare(2, 6, "a"))
	b.AddAhead(2, 5, 3, backlogPrepare(3, 6, "a")) // the node moved to view 2 without reading them
	b.Advance(2, 6)
	require.Empty(t, b.Messages(2, 6))
	b.Advance(3, 6)
	require.Len(t, b.Messages(3, 6), 1)

	// A vote that arrives again in the view does not give way to the one kept ahead.
	early, again := backlogCommit(4, 7), backlogCommit(4, 7)
	b.AddAhead(3, 6, 2, early)
	b.Add(4, 1, 2, again)
	b.AddAhead(3, 6, 2, early)
	b.Advance(4, 6)
	msgs := b.Messages(4, 7)
	require.Len(t, msgs, 1)
	require.Same(t, again, msgs[0].Message)
}
