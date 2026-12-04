// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/asn1"
	"encoding/base64"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"google.golang.org/protobuf/proto"
)

type proposalInfo struct {
	digest string
	view   uint64
	seq    uint64
}

func viewNumber(m *protos.Message) uint64 {
	if pp := m.GetPrePrepare(); pp != nil {
		return pp.GetView()
	}

	if prp := m.GetPrepare(); prp != nil {
		return prp.GetView()
	}

	if cmt := m.GetCommit(); cmt != nil {
		return cmt.GetView()
	}

	return math.MaxUint64
}

func proposalSequence(m *protos.Message) uint64 {
	if pp := m.GetPrePrepare(); pp != nil {
		return pp.GetSeq()
	}

	if prp := m.GetPrepare(); prp != nil {
		return prp.GetSeq()
	}

	if cmt := m.GetCommit(); cmt != nil {
		return cmt.GetSeq()
	}

	return math.MaxUint64
}

// MarshalOrPanic marshals or panics when an error occurs
func MarshalOrPanic(msg proto.Message) []byte {
	b, err := proto.Marshal(msg)
	if err != nil {
		panic(err)
	}
	return b
}

func getLeaderID(
	view uint64,
	n uint64,
	nodes []uint64,
	leaderRotation bool,
	decisionsInView uint64,
	decisionsPerLeader uint64,
	blacklist []uint64,
) uint64 {
	blackListed := make(map[uint64]struct{})
	for _, i := range blacklist {
		blackListed[i] = struct{}{}
	}

	if !leaderRotation {
		return nodes[view%n]
	}

	for i := range nodes {
		index := (view + (decisionsInView / decisionsPerLeader)) + uint64(i)
		node := nodes[index%n]
		_, exists := blackListed[node]
		if !exists {
			return node
		}
	}

	panic(fmt.Sprintf("all %d nodes are blacklisted", len(nodes)))
}

type vote struct {
	*protos.Message
	sender uint64
}

type voteSet struct {
	validVote func(voter uint64, message *protos.Message) bool
	voted     map[uint64]struct{}
	votes     chan *vote
}

func (vs *voteSet) clear(n uint64) {
	// Drain the votes channel
	for len(vs.votes) > 0 {
		<-vs.votes
	}

	vs.voted = make(map[uint64]struct{}, n)
	vs.votes = make(chan *vote, n)
}

func (vs *voteSet) registerVote(voter uint64, message *protos.Message) {
	if !vs.validVote(voter, message) {
		return
	}

	_, hasVoted := vs.voted[voter]
	if hasVoted {
		// Received double vote
		return
	}

	vs.voted[voter] = struct{}{}
	vs.votes <- &vote{Message: message, sender: voter}
}

type nextViews struct {
	n map[uint64]uint64
}

func (nv *nextViews) clear() {
	nv.n = make(map[uint64]uint64)
}

func (nv *nextViews) registerNext(next uint64, sender uint64) {
	if next <= nv.n[sender] {
		return
	}

	nv.n[sender] = next
}

func (nv *nextViews) sendRecv(next uint64, sender uint64) bool {
	return next == nv.n[sender]
}

type incMsg struct {
	*protos.Message
	sender uint64
}

// computeQuorum calculates the quorums size Q, given a cluster size N.
//
// The calculation satisfies the following:
// Given a cluster size of N nodes, which tolerates f failures according to:
//
//	f = argmax ( N >= 3f+1 )
//
// Q is the size of the quorum such that:
//
//	any two subsets q1, q2 of size Q, intersect in at least f+1 nodes.
//
// Note that this is different from N-f (the number of correct nodes), when N=3f+3. That is, we have two extra nodes
// above the minimum required to tolerate f failures.
func computeQuorum(n uint64) (q int, f int) {
	f = (int(n) - 1) / 3
	q = int(math.Ceil((float64(n) + float64(f) + 1) / 2.0))
	return
}

// InFlightData records proposals that are in-flight,
// as well as their corresponding prepares.
//
// With a pipeline depth above one several proposals are in flight at the same time, so the
// entries are keyed by proposal sequence. The getters report the lowest sequence in flight:
// the view change protocol recovers one proposal, the one with sequence maxLastDecision+1,
// and that is the lowest undelivered sequence. With a single entry (the sequential case) the
// getters return that entry, exactly as before.
type InFlightData struct {
	lock    sync.RWMutex
	entries map[uint64]*inFlightProposalData
	// carried are the proposals that the last view change carries into carriedView (setCarried).
	carriedView uint64
	carried     []types.Proposal
}

type inFlightProposalData struct {
	proposal *types.Proposal
	prepared bool
	// view is the view the proposal is in flight in, if viewKnown: the view in its metadata, or the later view that
	// a view change carried it into (StoreProposalIn). Its prepares, and so its commit, are of that view.
	view      uint64
	viewKnown bool
}

// lowest returns the entry with the lowest sequence, or nil if there is none. Call under the lock.
func (ifp *InFlightData) lowest() *inFlightProposalData {
	var (
		lowestSeq uint64
		lowest    *inFlightProposalData
	)
	for seq, entry := range ifp.entries {
		if lowest == nil || seq < lowestSeq {
			lowestSeq, lowest = seq, entry
		}
	}
	return lowest
}

// InFlightProposal returns the in-flight proposal with the lowest sequence, or nil if there is no such.
func (ifp *InFlightData) InFlightProposal() *types.Proposal {
	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	entry := ifp.lowest()
	if entry == nil {
		return nil
	}

	return entry.proposal
}

// IsInFlightPrepared returns true if the in-flight proposal with the lowest sequence is prepared.
func (ifp *InFlightData) IsInFlightPrepared() bool {
	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	entry := ifp.lowest()
	if entry == nil {
		return false
	}

	return entry.prepared
}

// InFlightProposalAndPrepared returns the in-flight proposal with the lowest sequence, or nil if there is no such,
// together with whether it is prepared, so that the two are never taken from different proposals.
func (ifp *InFlightData) InFlightProposalAndPrepared() (*types.Proposal, bool) {
	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	entry := ifp.lowest()
	if entry == nil {
		return nil, false
	}

	return entry.proposal, entry.prepared
}

// StoreProposal stores an in-flight proposal under the sequence in its metadata.
// A proposal whose metadata cannot be unmarshaled is stored under sequence 0; on the
// operational path the metadata was verified before the proposal is stored.
func (ifp *InFlightData) StoreProposal(prop types.Proposal) {
	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(prop.Metadata, md); err != nil {
		md = &protos.ViewMetadata{}
	}
	ifp.StoreProposalAt(md.GetLatestSequence(), prop)
}

// StoreProposalAt stores an in-flight proposal under the given sequence, replacing an entry with that sequence.
func (ifp *InFlightData) StoreProposalAt(seq uint64, prop types.Proposal) {
	ifp.StoreProposalIn(0, seq, prop)
}

// StoreProposalIn stores an in-flight proposal under the given sequence, replacing an entry with that sequence, as
// pre-prepared in the given view: the view in its metadata, or a later one that a view change carried it into, which
// is then the view of its prepares.
func (ifp *InFlightData) StoreProposalIn(view, seq uint64, prop types.Proposal) {
	p := prop

	entry := &inFlightProposalData{proposal: &p}
	if len(p.Metadata) > 0 {
		md := &protos.ViewMetadata{}
		if proto.Unmarshal(p.Metadata, md) == nil {
			entry.view, entry.viewKnown = max(md.GetViewId(), view), true
		}
	}

	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	if ifp.entries == nil {
		ifp.entries = make(map[uint64]*inFlightProposalData)
	}
	// If the proposal is the one already in flight under that sequence, its prepared flag is kept: storing the same
	// proposal again, as when its view restarts or a view change carries it, doesn't undo its prepares.
	old := ifp.entries[seq]
	entry.prepared = old != nil && old.prepared && old.proposal != nil && sameProposal(*old.proposal, p)
	ifp.entries[seq] = entry
}

// IsPreparedProposal returns whether the given proposal is in flight, and is prepared.
func (ifp *InFlightData) IsPreparedProposal(prop types.Proposal) bool {
	if ifp == nil {
		return false
	}

	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	for _, entry := range ifp.entries {
		if entry.prepared && entry.proposal != nil && sameProposal(*entry.proposal, prop) {
			return true
		}
	}
	return false
}

// preparedAbove returns whether a proposal with a sequence above the given one is in flight and prepared. Only a
// view with a pipeline depth above one has such proposals.
func (ifp *InFlightData) preparedAbove(seq uint64) bool {
	if ifp == nil {
		return false
	}

	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	for s, entry := range ifp.entries {
		if s > seq && entry.prepared {
			return true
		}
	}
	return false
}

// setCarried records the proposals that a view change carries into the given view, lowest sequence first and
// contiguous. The first of them is the one the view changer hands to the controller; the view takes the ones after it
// from here (carriedAfter). With a pipeline depth of one there is at most one, so nothing is taken from here.
func (ifp *InFlightData) setCarried(view uint64, carried []types.Proposal) {
	if ifp == nil {
		return
	}

	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	ifp.carriedView = view
	ifp.carried = carried
}

// carriedAfter returns the proposals that the view change into the given view carries for the sequences right after
// the given one, in order, or nil if there are none.
func (ifp *InFlightData) carriedAfter(view, seq uint64) []types.Proposal {
	if ifp == nil {
		return nil
	}

	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	if ifp.carriedView != view {
		return nil
	}
	var after []types.Proposal
	for i := range ifp.carried {
		carriedSeq, ok := carriedSequence(&ifp.carried[i])
		if !ok || carriedSeq <= seq {
			continue
		}
		if carriedSeq != seq+uint64(len(after))+1 {
			break
		}
		after = append(after, ifp.carried[i])
	}
	return after
}

// carriedEnd returns the highest sequence that the view change into the given view carries a proposal for, or the
// given sequence if it carries none above it.
func (ifp *InFlightData) carriedEnd(view, seq uint64) uint64 {
	return seq + uint64(len(ifp.carriedAfter(view, seq)))
}

// sameProposal returns whether the two proposals have the same digest, which is what prepares are for. It compares
// the metadata first, which is small and differs between proposals of different sequences, so that it rarely
// computes the digests.
func sameProposal(a, b types.Proposal) bool {
	return bytes.Equal(a.Metadata, b.Metadata) && a.Digest() == b.Digest()
}

// proposalFromProto returns the proposal in the given message. It sets every field that the proposal's digest covers.
func proposalFromProto(prop *protos.Proposal) types.Proposal {
	return types.Proposal{
		VerificationSequence: int64(prop.GetVerificationSequence()),
		Metadata:             prop.GetMetadata(),
		Payload:              prop.GetPayload(),
		Header:               prop.GetHeader(),
	}
}

// countsInView returns whether deciding a proposal with the given metadata counts as a decision in the given view. A
// proposal carried from an earlier view keeps the metadata of that view, so it doesn't. Any other proposal counts, as it
// did before proposals were carried.
func countsInView(md *protos.ViewMetadata, view uint64) bool {
	return md.GetViewId() >= view
}

// proposalToProto returns the given proposal as a message.
func proposalToProto(proposal types.Proposal) *protos.Proposal {
	return &protos.Proposal{
		Header:               proposal.Header,
		Payload:              proposal.Payload,
		Metadata:             proposal.Metadata,
		VerificationSequence: uint64(proposal.VerificationSequence),
	}
}

// StorePrepares stores alongside the already stored in-flight proposal of the given sequence that it is prepared.
// When no proposal is stored under that sequence but exactly one proposal is in flight, that one is marked, as
// it was when a single proposal was tracked (a proposal stored without metadata is under sequence 0).
// The prepared flag is evidence about one proposal: with several proposals in flight it is refused, and false
// returned, when the commit it comes from names another view than the one the proposal is in flight in (its
// metadata's, or the one it was carried into).
func (ifp *InFlightData) StorePrepares(view, seq uint64) bool {
	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	entry, exists := ifp.entries[seq]
	if !exists {
		if len(ifp.entries) != 1 {
			panic("stored prepares but proposal is not initialized")
		}
		for s, only := range ifp.entries {
			seq, entry = s, only
		}
	}

	// A single proposal in flight is marked whatever the view of the commit, as it was when a single proposal was
	// tracked: the commit can only be about it.
	if len(ifp.entries) > 1 && entry.viewKnown && entry.view != view {
		return false
	}

	ifp.entries[seq] = &inFlightProposalData{proposal: entry.proposal, prepared: true, view: entry.view, viewKnown: entry.viewKnown}
	return true
}

// inFlightEntry is one proposal in flight, as reported to a view change.
type inFlightEntry struct {
	seq      uint64
	proposal *types.Proposal
	prepared bool
}

// inFlightEntries returns every in-flight proposal, lowest sequence first.
func (ifp *InFlightData) inFlightEntries() []inFlightEntry {
	ifp.lock.RLock()
	defer ifp.lock.RUnlock()

	all := make([]inFlightEntry, 0, len(ifp.entries))
	for seq, entry := range ifp.entries {
		all = append(all, inFlightEntry{seq: seq, proposal: entry.proposal, prepared: entry.prepared})
	}
	slices.SortFunc(all, func(a, b inFlightEntry) int { return cmp.Compare(a.seq, b.seq) })
	return all
}

// clearAbove forgets every in-flight proposal with a sequence above the given one: when a view starts at that
// sequence, the proposals above it belong to the suffix the view change discarded (rule D1), and must not be
// reported as in flight by the next view change. The entry at the sequence itself stays: it is the proposal the
// previous view did not get decided, which the next view change reports again, as the sequential view always did.
func (ifp *InFlightData) clearAbove(seq uint64) {
	if ifp == nil { // a controller built without in-flight data (tests)
		return
	}
	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	for s := range ifp.entries {
		if s > seq {
			delete(ifp.entries, s)
		}
	}
}

func (ifp *InFlightData) clear() {
	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	ifp.entries = nil
}

// clearUpTo forgets every in-flight proposal with a sequence up to and including the given one,
// which was synced from the other nodes, so it is no longer in flight.
func (ifp *InFlightData) clearUpTo(seq uint64) {
	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	for s := range ifp.entries {
		if s <= seq {
			delete(ifp.entries, s)
		}
	}
}

// pruneDelivered forgets the in-flight proposals with a sequence up to and including the delivered one,
// except for the entry with the highest sequence, which stays even when it was delivered: the sequential
// case keeps its single entry after delivery, so what a view data message carries is unchanged (a delivered
// proposal is not reported as in flight anyway, only its prepared flag is carried). With several entries
// the delivered ones go, so the lowest entry is the proposal that is actually in flight.
func (ifp *InFlightData) pruneDelivered(seq uint64) {
	if ifp == nil { // a controller built without in-flight data (tests)
		return
	}
	ifp.lock.Lock()
	defer ifp.lock.Unlock()

	var highest uint64
	for s := range ifp.entries {
		highest = max(highest, s)
	}
	for s := range ifp.entries {
		if s <= seq && s != highest {
			delete(ifp.entries, s)
		}
	}
}

// ProposalMaker implements ProposerBuilder
type ProposalMaker struct {
	DecisionsPerLeader uint64
	N                  uint64
	NodesList          []uint64
	SelfID             uint64
	Decider            Decider
	FailureDetector    FailureDetector
	Sync               Synchronizer
	Logger             api.Logger
	MetricsBlacklist   *api.MetricsBlacklist
	MetricsView        *api.MetricsView
	Comm               Comm
	Verifier           api.Verifier
	Signer             api.Signer
	MembershipNotifier api.MembershipNotifier
	State              State
	InFlight           *InFlightData
	InMsqQSize         int
	ViewSequences      *atomic.Value
	restoreOnceFromWAL sync.Once
	Checkpoint         *types.Checkpoint
	// PipelineDepth is the number of proposals a view lets its leader have in flight (0 = 1, sequential).
	PipelineDepth uint64
	// PrePrepareResendInterval is how often the leader of a view with a depth above one resends its open pre-prepares.
	PrePrepareResendInterval time.Duration
	// Barrier tells which proposals a view with a depth above one processes alone; nil means none.
	Barrier api.PipelineBarrier
	// AdaptiveDepth makes the leader of a view with a depth above one track the lag of its followers.
	AdaptiveDepth bool
	// Backlog is where a view with a depth above one finds the messages of the sequences above the ones it
	// accepts, and those that arrived before it started; nil with a depth of one.
	Backlog *MessageBacklog
}

// NewProposer returns a new view, its phase, and the carried proposal it starts with (ProposerBuilder).
func (pm *ProposalMaker) NewProposer(leader, proposalSequence, viewNum, decisionsInView uint64, quorumSize int, carried *types.Proposal) (proposer Proposer, phase Phase, startsWith *types.Proposal) {
	view := &View{
		RetrieveCheckpoint: pm.Checkpoint.Get,
		DecisionsPerLeader: pm.DecisionsPerLeader,
		N:                  pm.N,
		NodesList:          pm.NodesList,
		LeaderID:           leader,
		SelfID:             pm.SelfID,
		Quorum:             quorumSize,
		Number:             viewNum,
		Decider:            pm.Decider,
		FailureDetector:    pm.FailureDetector,
		Sync:               pm.Sync,
		Logger:             pm.Logger,
		Comm:               pm.Comm,
		Verifier:           pm.Verifier,
		Signer:             pm.Signer,
		MembershipNotifier: pm.MembershipNotifier,
		ProposalSequence:   proposalSequence,
		DecisionsInView:    decisionsInView,
		State:              pm.State,
		InFlight:           pm.InFlight,
		InMsgQSize:         pm.InMsqQSize,
		ViewSequences:      pm.ViewSequences,
		MetricsBlacklist:   pm.MetricsBlacklist,
		MetricsView:        pm.MetricsView,

		PipelineDepth:            pm.PipelineDepth,
		PrePrepareResendInterval: pm.PrePrepareResendInterval,
		Barrier:                  pm.Barrier,
		AdaptiveDepth:            pm.AdaptiveDepth,
		Backlog:                  pm.Backlog,
	}

	var restoredCarried *types.Proposal
	pm.restoreOnceFromWAL.Do(func() {
		err := pm.State.Restore(view)
		if err != nil {
			pm.Logger.Panicf("Failed restoring view from WAL: %v", err)
		}
		restoredCarried = carriedInto(view)
	})

	if proposalSequence > view.ProposalSequence {
		view.ProposalSequence = proposalSequence
		view.DecisionsInView = decisionsInView
	}

	// The restore can put the view in the middle of a proposal of an earlier view, which the node left for this one, so
	// this view starts afresh at that sequence, and can start with a carried proposal there.
	if viewNum > view.Number {
		view.Number = viewNum
		view.DecisionsInView = decisionsInView
		view.Phase = COMMITTED
		view.restored = nil
		view.restoredCount = 0
		restoredCarried = nil
	}

	// A view restored in the middle of a carried proposal starts with it. Otherwise it uses carried only if it isn't in
	// the middle of a proposal and starts at carried's sequence, which the restore can have moved it past.
	// The restore puts a view in the middle of a proposal only at the sequence it starts at, so the check of the
	// restored proposal's sequence is only defensive.
	switch {
	case restoredCarried != nil && carriedFor(restoredCarried, view.ProposalSequence):
		if carried != nil && !sameProposal(*carried, *restoredCarried) {
			pm.Logger.Warnf("View %d is in the middle of a carried proposal at sequence %d, so it doesn't use another one", view.Number, view.ProposalSequence)
		}
		startsWith = restoredCarried
	case carried != nil && view.Phase != COMMITTED:
		pm.Logger.Warnf("View %d is in the middle of a proposal at sequence %d, so it doesn't use the carried proposal", view.Number, view.ProposalSequence)
	case carried != nil && !carriedFor(carried, view.ProposalSequence):
		pm.Logger.Warnf("View %d starts at sequence %d, which the carried proposal isn't for, so it doesn't use it", view.Number, view.ProposalSequence)
	case carried != nil:
		view.Carried = carried
		view.carriedTail = pm.InFlight.carriedAfter(view.Number, view.ProposalSequence)
		startsWith = carried
	}

	// Published after the restore, which can move the view to a later sequence
	view.carriedAtStart = startsWith
	view.publishSequence(true)

	view.MetricsView.ViewNumber.Set(float64(view.Number))
	view.MetricsView.LeaderID.Set(float64(view.LeaderID))
	view.MetricsView.ProposalSequence.Set(float64(view.ProposalSequence))
	view.MetricsView.DecisionsInView.Set(float64(view.DecisionsInView))
	view.MetricsView.Phase.Set(float64(view.Phase))

	return view, view.Phase, startsWith
}

// isLastDecision returns whether the proposal is the given last decision, which a node at genesis has none of.
func isLastDecision(lastDecision *protos.Proposal, proposal types.Proposal) bool {
	return lastDecision.GetMetadata() != nil && sameProposal(proposalFromProto(lastDecision), proposal)
}

// carriedFor returns whether the carried proposal is for the given sequence.
func carriedFor(carried *types.Proposal, seq uint64) bool {
	carriedSeq, ok := carriedSequence(carried)
	return ok && carriedSeq == seq
}

// carriedSequence returns the sequence that the carried proposal is for, or false if there is none or its metadata
// can't be read.
func carriedSequence(carried *types.Proposal) (uint64, bool) {
	if carried == nil {
		return 0, false
	}
	md := &protos.ViewMetadata{}
	if proto.Unmarshal(carried.Metadata, md) != nil {
		return 0, false
	}
	return md.GetLatestSequence(), true
}

// carriedInto returns the proposal that the view, just restored from the write ahead log, is in the middle of, if it
// was carried into the view from an earlier one, or nil.
func carriedInto(view *View) *types.Proposal {
	inFlight := view.inFlightProposal
	if len(view.restored) > 0 {
		inFlight = view.restored[0].proposal // the one at the view's sequence
	}
	if inFlight == nil || (view.Phase != PROPOSED && view.Phase != PREPARED) {
		return nil
	}
	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(inFlight.Metadata, md); err != nil || countsInView(md, view.Number) {
		return nil
	}
	return inFlight
}

// ViewSequence indicates if a view is currently active and its current proposal sequence
type ViewSequence struct {
	ViewActive      bool
	ViewNum         uint64
	ProposalSeq     uint64
	DecisionsInView uint64          // the decisions the view counted before ProposalSeq
	Carried         *types.Proposal // the proposal carried into the view at ProposalSeq, if it is still there
}

// MsgToString converts a given message to a printable string
func MsgToString(m *protos.Message) string {
	if m == nil {
		return "empty message"
	}
	switch m.GetContent().(type) {
	case *protos.Message_PrePrepare:
		return prePrepareToString(m.GetPrePrepare())
	case *protos.Message_NewView:
		return newViewToString(m.GetNewView())
	case *protos.Message_ViewData:
		return signedViewDataToString(m.GetViewData())
	case *protos.Message_HeartBeat:
		return heartBeatToString(m.GetHeartBeat())
	case *protos.Message_HeartBeatResponse:
		return heartBeatResponseToString(m.GetHeartBeatResponse())
	case *protos.Message_StateTransferResponse:
		return stateTransferResponseToString(m.GetStateTransferResponse())
	default:
		return m.String()
	}
}

func prePrepareToString(prp *protos.PrePrepare) string {
	if prp == nil {
		return "<empty PrePrepare>"
	}
	if prp.GetProposal() == nil {
		return fmt.Sprintf("<PrePrepare with view: %d, seq: %d, empty proposal>", prp.GetView(), prp.GetSeq())
	}
	return fmt.Sprintf("<PrePrepare with view: %d, seq: %d, payload of %d bytes, header: %s>",
		prp.GetView(), prp.GetSeq(), len(prp.GetProposal().GetPayload()), base64.StdEncoding.EncodeToString(prp.GetProposal().GetHeader()))
}

func newViewToString(nv *protos.NewView) string {
	if nv == nil || nv.SignedViewData == nil {
		return "<empty NewView>"
	}
	buff := bytes.Buffer{}
	buff.WriteString("< NewView with ")
	for i, svd := range nv.GetSignedViewData() {
		buff.WriteString(signedViewDataToString(svd))
		if i == len(nv.GetSignedViewData())-1 {
			break
		}
		buff.WriteString(", ")
	}
	buff.WriteString(">")
	return buff.String()
}

func signedViewDataToString(svd *protos.SignedViewData) string {
	if svd == nil {
		return "empty ViewData"
	}
	vd := &protos.ViewData{}
	if err := proto.Unmarshal(svd.GetRawViewData(), vd); err != nil {
		return fmt.Sprintf("<malformed viewdata from %d>", svd.GetSigner())
	}

	return fmt.Sprintf("<ViewData signed by %d with NextView: %d>",
		svd.GetSigner(), vd.GetNextView())
}

func heartBeatToString(hb *protos.HeartBeat) string {
	if hb == nil {
		return "empty HeartBeat"
	}

	return fmt.Sprintf("<HeartBeat with view: %d, seq: %d", hb.GetView(), hb.GetSeq())
}

func heartBeatResponseToString(hbr *protos.HeartBeatResponse) string {
	if hbr == nil {
		return "empty HeartBeatResponse"
	}

	return fmt.Sprintf("<HeartBeatResponse with view: %d", hbr.GetView())
}

func stateTransferResponseToString(response *protos.StateTransferResponse) string {
	if response == nil {
		return "empty StateTransferResponse"
	}
	if response.GetCarried() == nil {
		return fmt.Sprintf("<StateTransferResponse with view: %d, seq: %d>", response.GetViewNum(), response.GetSequence())
	}

	return fmt.Sprintf("<StateTransferResponse with view: %d, seq: %d, carried payload of %d bytes>",
		response.GetViewNum(), response.GetSequence(), len(response.GetCarried().GetPayload()))
}

type blacklist struct {
	currentLeader      uint64
	leaderRotation     bool
	prevMD             *protos.ViewMetadata
	n                  uint64
	nodes              []uint64
	currView           uint64
	preparesFrom       map[uint64]*protos.PreparesFrom
	logger             api.Logger
	metricsBlacklist   *api.MetricsBlacklist
	f                  int
	decisionsPerLeader uint64
}

func (bl blacklist) computeUpdate() []uint64 {
	newBlacklist := bl.prevMD.GetBlackList()
	viewBeforeViewChanges := bl.prevMD.GetViewId()

	bl.logger.Debugf("view before: %d, current view: %d", viewBeforeViewChanges, bl.currView)

	// In case the previous view is different from this view, then we had a view change.
	// Thus, we need to add some nodes to the blacklist.
	if viewBeforeViewChanges != bl.currView {
		// If we are in the first proposal, then the leader ID of the previous view is not computed with an offset.
		// However, if we are in any subsequent proposal, then the previous leader's ID was computed by adding 1 to the
		// latest decisions in view that was committed.
		offset := uint64(1)
		if bl.prevMD.GetLatestSequence() == 0 {
			offset = 0
		}

		// Locate every leader of all views previous to this views.
		for viewPreviousToThisView := viewBeforeViewChanges; viewPreviousToThisView < bl.currView; viewPreviousToThisView++ {
			bl.logger.Debugf("viewPreviousToThisView: %d, N: %d, Nodes: %v, rotation: %v, decisions in view: %d, decisions per leader: %d, blacklist: %v",
				viewPreviousToThisView, bl.n, bl.nodes, bl.leaderRotation, bl.prevMD.GetDecisionsInView(), bl.decisionsPerLeader, bl.prevMD.GetBlackList())
			leaderID := getLeaderID(viewPreviousToThisView, bl.n, bl.nodes, bl.leaderRotation, bl.prevMD.GetDecisionsInView()+offset, bl.decisionsPerLeader, bl.prevMD.GetBlackList())
			if leaderID == bl.currentLeader {
				bl.logger.Debugf("Skipping blacklisting current node (%d)", leaderID)
				continue
			}
			// Add that leader to the blacklist, because it did not drive any proposal, hence we skipped it because of view changes.
			newBlacklist = append(newBlacklist, leaderID)
			bl.logger.Infof("Blacklisting %d", leaderID)
		}
	} else {
		// We are in the same view, hence we can remove some nodes from the blacklist, if applicable,
		// because they helped us drive from the previous sequence to this sequence.
		// Compute the new blacklist according to your collected attestations on prepares sent
		// in previous round.
		newBlacklist = pruneBlacklist(newBlacklist, bl.preparesFrom, bl.f, bl.nodes, bl.logger)
	}

	// If blacklist is too big, remove items from its beginning
	for len(newBlacklist) > bl.f {
		bl.logger.Infof("Removing %d from %d sized blacklist due to size constraint", newBlacklist[0], len(newBlacklist))
		newBlacklist = newBlacklist[1:]
	}

	if len(bl.prevMD.GetBlackList()) != len(newBlacklist) {
		bl.logger.Infof("Blacklist changed: %v --> %v", bl.prevMD.GetBlackList(), newBlacklist)
	}

	newBlacklistMap := make(map[uint64]bool, len(newBlacklist))
	for _, node := range newBlacklist {
		newBlacklistMap[node] = true
	}
	for _, node := range bl.nodes {
		inBlacklist := newBlacklistMap[node]
		bl.metricsBlacklist.NodesInBlackList.With(
			bl.metricsBlacklist.LabelsForWith("blackid", strconv.FormatUint(node, 10))...,
		).Set(btoi(inBlacklist))
	}
	bl.metricsBlacklist.CountBlackList.Set(float64(len(newBlacklist)))

	return newBlacklist
}

func btoi(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// pruneBlacklist receives the previous blacklist, prepare acknowledgements from nodes, and returns
// the new blacklist such that a node that was observed by more than f observers is removed from the blacklist,
// and all nodes that no longer exist are also removed from the blacklist.
func pruneBlacklist(prevBlacklist []uint64, preparesFrom map[uint64]*protos.PreparesFrom, f int, nodes []uint64, logger api.Logger) []uint64 {
	if len(prevBlacklist) == 0 {
		logger.Debugf("Blacklist empty, nothing to prune")
		return prevBlacklist
	}
	logger.Debugf("Pruning blacklist %v with %d acknowledgements, f=%d, n=%d", prevBlacklist, len(preparesFrom), f, len(nodes))
	// Build a set of all nodes
	currentNodeIDs := make(map[uint64]struct{})
	for _, n := range nodes {
		currentNodeIDs[n] = struct{}{}
	}

	// For each sender of a prepare, count the number of commit signatures which acknowledge receiving a prepare from it.
	nodeID2Acks := make(map[uint64]int)
	for from, gotPrepareFrom := range preparesFrom {
		logger.Debugf("%d observed prepares from %v", from, gotPrepareFrom)
		for _, prepareSender := range gotPrepareFrom.GetIds() {
			nodeID2Acks[prepareSender]++
		}
	}

	var newBlackList []uint64
	for _, blackListedNode := range prevBlacklist {
		// Purge nodes that were removed by a reconfiguration
		if _, exists := currentNodeIDs[blackListedNode]; !exists {
			logger.Infof("Node %d no longer exists, removing it from the blacklist", blackListedNode)
			continue
		}

		// Purge nodes that have enough attestations of being alive
		observers := nodeID2Acks[blackListedNode]
		if observers > f {
			logger.Infof("Node %d was observed sending a prepare by %d nodes, removing it from blacklist", blackListedNode, observers)
			continue
		}
		newBlackList = append(newBlackList, blackListedNode)
	}

	return newBlackList
}

func CommitSignaturesDigest(sigs []*protos.Signature) []byte {
	if len(sigs) == 0 {
		return nil
	}
	idb := IntDoubleBytes{}
	for _, sig := range sigs {
		s := IntDoubleByte{
			A: int64(sig.GetSigner()),
			B: sig.GetValue(),
			C: sig.GetMsg(),
		}
		idb.A = append(idb.A, s)
	}

	serializedSignatures, err := asn1.Marshal(idb)
	if err != nil {
		panic(fmt.Sprintf("failed serializing signatures: %v", err))
	}

	h := sha256.New()
	h.Write(serializedSignatures)
	return h.Sum(nil)
}

type IntDoubleByte struct {
	A    int64
	B, C []byte
}

type IntDoubleBytes struct {
	A []IntDoubleByte
}

// storedWindows is how many windows of sequences above its low watermark a node keeps messages for, at a
// depth above one. A follower delivers a sequence only once it holds a commit quorum for it, while the leader
// moves on with the quorum of the other nodes, so up to f followers may fall behind the leader's low watermark
// by more than one delivery; the pre-prepares the leader sends then are above the follower's processing
// window, and dropping them would leave the follower waiting for a resend or a sync. Keeping them, as PBFT
// keeps the messages up to its high watermark, lets the follower process them as soon as its own window
// reaches them. A sequence is still processed only inside [low, low+W), so the prefix rule of the window is
// not affected.
const storedWindows = 4

// acceptDepth returns how far above its low watermark a node with the given pipeline depth accepts messages,
// and so how far behind the leader a follower may be while it still holds everything it needs to catch up:
// one sequence with depth 1 (the next sequence, as it always was), storedWindows windows above that.
func acceptDepth(depth uint64) uint64 {
	if depth <= 1 {
		return 1
	}
	return storedWindows * depth
}

// keptWindows is how many windows of sequences above its low watermark a node with a depth above one keeps
// messages for outside its view (MessageBacklog). It bounds how far the other nodes may move on while a node
// synchronizes, for the node to continue from the sequence it synchronized to: a synchronization that takes
// longer than the others take to decide that many sequences is followed by another one.
const keptWindows = 16

// catchUpDepth returns how far above its low watermark a node with the given pipeline depth holds messages
// for, in its view or in the backlog, and so how far behind the leader it may be without synchronizing: with
// depth 1 there is no backlog and it is acceptDepth, above it keptWindows windows.
func catchUpDepth(depth uint64) uint64 {
	if depth <= 1 {
		return acceptDepth(depth)
	}
	return keptWindows * depth
}

// followerLagLimit is the lag above which a leader stops waiting for a follower (View.FollowerLag): the
// follower's window is that far below the leader's, so the highest sequence the leader has in flight is
// outside what the follower accepts.
func followerLagLimit(depth uint64) uint64 {
	return acceptDepth(depth) - depth
}
