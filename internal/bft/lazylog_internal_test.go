// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"fmt"
	"testing"

	"github.com/hyperledger/SmartBFT/pkg/api"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// debugRecorder keeps the arguments of every debug record as they were passed, and the line a
// logger that formats them would print.
type debugRecorder struct {
	api.Logger
	args  [][]any
	lines []string
}

func (l *debugRecorder) Debugf(template string, args ...any) {
	l.args = append(l.args, args)
	l.lines = append(l.lines, fmt.Sprintf(template, args...))
}

type nopLeaderMonitor struct {
	LeaderMonitor
}

func (nopLeaderMonitor) ProcessMsg(uint64, *protos.Message) {}

func lazyLogMessages() map[string]*protos.Message {
	proposal := &protos.Proposal{Header: []byte{1, 2, 3}, Payload: []byte{4, 5, 6, 7}, Metadata: []byte{8}}
	return map[string]*protos.Message{
		"nil":   nil,
		"empty": {},
		"pre-prepare": {Content: &protos.Message_PrePrepare{PrePrepare: &protos.PrePrepare{
			View: 1, Seq: 2, Proposal: proposal,
		}}},
		"prepare": {Content: &protos.Message_Prepare{Prepare: &protos.Prepare{View: 1, Seq: 2, Digest: "digest"}}},
		"commit": {Content: &protos.Message_Commit{Commit: &protos.Commit{
			View: 1, Seq: 2, Digest: "digest",
			Signature: &protos.Signature{Signer: 3, Value: make([]byte, 72), Msg: make([]byte, 256)},
		}}},
		"view change": {Content: &protos.Message_ViewChange{ViewChange: &protos.ViewChange{NextView: 2, Reason: "reason"}}},
		"view data": {Content: &protos.Message_ViewData{ViewData: &protos.SignedViewData{
			Signer: 3, RawViewData: []byte{1, 2}, Signature: []byte{3},
		}}},
		"new view": {Content: &protos.Message_NewView{NewView: &protos.NewView{SignedViewData: []*protos.SignedViewData{
			{Signer: 3, RawViewData: []byte{1, 2}, Signature: []byte{3}},
		}}}},
		"heartbeat":          {Content: &protos.Message_HeartBeat{HeartBeat: &protos.HeartBeat{View: 1, Seq: 2}}},
		"heartbeat response": {Content: &protos.Message_HeartBeatResponse{HeartBeatResponse: &protos.HeartBeatResponse{View: 1}}},
	}
}

// TestMsgStringerPrintsWhatMsgToStringPrints makes sure a log line built from a msgStringer is the
// line that was built from MsgToString, for every kind of message and for both verbs in use.
func TestMsgStringerPrintsWhatMsgToStringPrints(t *testing.T) {
	for name, m := range lazyLogMessages() {
		t.Run(name, func(t *testing.T) {
			expected := MsgToString(m)
			require.Equal(t, expected+" "+expected, fmt.Sprintf("%s %v", msgStringer{m}, msgStringer{m}))
		})
	}
}

// TestProcessMessagesDefersMessageFormatting makes sure the controller hands the message to the
// logger unformatted, and that a logger which formats it prints the line it used to print.
func TestProcessMessagesDefersMessageFormatting(t *testing.T) {
	logger := &debugRecorder{}
	c := &Controller{ID: 4, Logger: logger, LeaderMonitor: nopLeaderMonitor{}}
	m := lazyLogMessages()["heartbeat"]

	c.ProcessMessages(3, m)

	require.Len(t, logger.args, 1)
	for _, arg := range logger.args[0] {
		_, isString := arg.(string)
		require.False(t, isString, "the message was formatted before the logger asked for it")
	}
	require.Equal(t, fmt.Sprintf("%d got message from %d: %s", 4, 3, MsgToString(m)), logger.lines[0])
}

// TestMsgStringerCostsNothingBelowDebug makes sure a logger that drops debug records does not pay
// for the conversion of the message.
func TestMsgStringerCostsNothingBelowDebug(t *testing.T) {
	config := zap.NewProductionConfig()
	config.Level = zap.NewAtomicLevelAt(zap.InfoLevel)
	basicLog, err := config.Build()
	require.NoError(t, err)
	logger := basicLog.Sugar()
	m := lazyLogMessages()["commit"]

	eager := testing.AllocsPerRun(100, func() {
		logger.Debugf("%d got message from %d: %s", 4, 3, MsgToString(m))
	})
	lazy := testing.AllocsPerRun(100, func() {
		logger.Debugf("%d got message from %d: %s", 4, 3, msgStringer{m})
	})

	require.Less(t, lazy, eager)
	require.LessOrEqual(t, lazy, 1.0)
}

func BenchmarkDebugfMessageBelowDebug(b *testing.B) {
	config := zap.NewProductionConfig()
	config.Level = zap.NewAtomicLevelAt(zap.InfoLevel)
	basicLog, err := config.Build()
	require.NoError(b, err)
	logger := basicLog.Sugar()
	m := lazyLogMessages()["commit"]

	b.Run("eager", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			logger.Debugf("%d got message from %d: %s", 4, 3, MsgToString(m))
		}
	})
	b.Run("lazy", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			logger.Debugf("%d got message from %d: %s", 4, 3, msgStringer{m})
		}
	})
}
