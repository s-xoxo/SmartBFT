// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"google.golang.org/protobuf/proto"
)

type StateRecorder struct {
	SavedMessages []*protos.SavedMessage
	TruncateTo    []bool
}

func (sr *StateRecorder) Save(message *protos.SavedMessage, truncateTo bool) error {
	sr.SavedMessages = append(sr.SavedMessages, message)
	sr.TruncateTo = append(sr.TruncateTo, truncateTo)
	return nil
}

func (*StateRecorder) Restore(_ *View) error {
	panic("should not be used")
}

type PersistedState struct {
	InFlightProposal *InFlightData
	Entries          [][]byte
	Logger           api.Logger
	WAL              api.WriteAheadLog
	Metrics          *api.MetricsState // may be nil

	// recordsSinceBoundary counts the records since the last truncation point, the one included: what a
	// restart would read back. With a pipeline it grows while the lowest open sequence stays open.
	recordsSinceBoundary int
}

func (ps *PersistedState) setRecordsSinceBoundary(n int) {
	ps.recordsSinceBoundary = n
	if ps.Metrics != nil {
		ps.Metrics.RecordsSinceBoundary.Set(float64(n))
	}
}

func (ps *PersistedState) Save(msgToSave *protos.SavedMessage, truncateTo bool) error {
	if proposed := msgToSave.GetProposedRecord(); proposed != nil {
		ps.storeProposal(proposed)
	}
	if prepared := msgToSave.GetCommit(); prepared != nil {
		ps.storePrepared(prepared)
	}

	b, err := proto.Marshal(msgToSave)
	if err != nil {
		ps.Logger.Panicf("Failed marshaling message: %v", err)
	}
	// The caller decides whether this record is a truncation point and passes the
	// flag explicitly. Save stores the flag as given and never infers it from the
	// message type or from shared state.
	if err := ps.WAL.Append(b, truncateTo); err != nil {
		return err
	}
	if truncateTo {
		ps.setRecordsSinceBoundary(1)
	} else {
		ps.setRecordsSinceBoundary(ps.recordsSinceBoundary + 1)
	}
	return nil
}

func (ps *PersistedState) storeProposal(proposed *protos.ProposedRecord) {
	prePrepare := proposed.GetPrePrepare()
	// Keyed by the pre-prepare's sequence and view, the ones the commit that may follow it carries. The view is later
	// than the one in the proposal's metadata if a view change carried the proposal.
	ps.InFlightProposal.StoreProposalIn(prePrepare.GetView(), prePrepare.GetSeq(), proposalFromProto(prePrepare.GetProposal()))
}

func (ps *PersistedState) storePrepared(commitMsg *protos.Message) {
	cmt := commitMsg.GetCommit()
	if !ps.InFlightProposal.StorePrepares(cmt.GetView(), cmt.GetSeq()) {
		ps.Logger.Warnf("The commit of sequence %d names view %d but the proposal in flight under that sequence is of another view; not marking it prepared", cmt.GetSeq(), cmt.GetView())
	}
}

func (ps *PersistedState) LoadNewViewIfApplicable() (*types.ViewAndSeq, error) {
	entries := ps.Entries
	if len(entries) == 0 {
		ps.Logger.Infof("Nothing to restore")
		return nil, nil
	}

	// A proposal or a commit can be appended after the new view record, so the
	// new view is not necessarily the last entry. Walk backwards to the latest
	// view transition.
	for i := range slices.Backward(entries) {
		persistedMessage := &protos.SavedMessage{}
		if err := proto.Unmarshal(entries[i], persistedMessage); err != nil {
			ps.Logger.Errorf("Failed unmarshaling entry %d from WAL: %v", i, err)
			return nil, fmt.Errorf("failed unmarshaling entry %d from WAL: %w", i, err)
		}
		if newViewMsg := persistedMessage.GetNewView(); newViewMsg != nil {
			ps.Logger.Infof("found a newView record in WAL")
			return &types.ViewAndSeq{View: newViewMsg.GetViewId(), Seq: newViewMsg.GetLatestSequence()}, nil
		}
		if persistedMessage.GetViewChange() != nil {
			// A later view change supersedes any new view before it.
			// LoadViewChangeIfApplicable sets the starting view in that case.
			ps.Logger.Infof("found a viewChange record after the last newView record")
			return nil, nil
		}
	}
	return nil, nil
}

// decisionsInView returns the decisions in view before the proposal of the given pre-prepare. A proposal carried into
// a later view keeps the metadata of the view it was proposed in, and doesn't count as a decision in the view it was
// carried into, so no decisions precede it in that view. A carry-over only moves a proposal to a later view, so a
// pre-prepare of an earlier view than its metadata doesn't change the metadata.
func decisionsInView(prePrepare *protos.PrePrepare, metadata *protos.ViewMetadata) uint64 {
	// The proposal was carried into the pre-prepare's view if it doesn't count in it.
	if !countsInView(metadata, prePrepare.GetView()) {
		return 0
	}
	return metadata.GetDecisionsInView()
}

// LoadLastProposalView returns the metadata of the latest proposal record, with the view of its pre-prepare.
// The built-in WAL drops a NewView record when the next pre-prepare is saved
// with truncateTo=true, so after a restart the proposal can be the only record
// that defines the view. A later NewView or ViewChange record takes precedence
// and makes this method return nil: LoadNewViewIfApplicable and
// LoadViewChangeIfApplicable handle those records.
// A proposal carried into a later view by a view change keeps the metadata of the view it was proposed in, so the
// view comes from the pre-prepare, and the proposal doesn't count as a decision in that view.
func (ps *PersistedState) LoadLastProposalView() (*protos.ViewMetadata, error) {
	for i := range slices.Backward(ps.Entries) {
		persistedMessage := &protos.SavedMessage{}
		if err := proto.Unmarshal(ps.Entries[i], persistedMessage); err != nil {
			ps.Logger.Errorf("Failed unmarshaling entry %d from WAL: %v", i, err)
			return nil, fmt.Errorf("failed unmarshaling entry %d from WAL: %w", i, err)
		}
		if persistedMessage.GetNewView() != nil || persistedMessage.GetViewChange() != nil {
			return nil, nil
		}
		proposed := persistedMessage.GetProposedRecord()
		if proposed == nil {
			// A commit record always follows its proposal record, so keep
			// walking backwards to find the proposal that carries the metadata.
			continue
		}
		prePrepare := proposed.GetPrePrepare()
		if prePrepare == nil {
			return nil, errors.New("proposed record has no pre-prepare")
		}

		metadata := &protos.ViewMetadata{}
		if err := proto.Unmarshal(prePrepare.GetProposal().GetMetadata(), metadata); err != nil {
			return nil, fmt.Errorf("failed unmarshaling proposal metadata: %w", err)
		}
		metadata.DecisionsInView = decisionsInView(prePrepare, metadata)
		metadata.ViewId = max(metadata.GetViewId(), prePrepare.GetView())
		return metadata, nil
	}
	return nil, nil
}

func (ps *PersistedState) LoadViewChangeIfApplicable() (*protos.ViewChange, error) {
	entries := ps.Entries
	if len(entries) == 0 {
		ps.Logger.Infof("Nothing to restore")
		return nil, nil
	}
	lastEntry := entries[len(entries)-1]
	lastPersistedMessage := &protos.SavedMessage{}
	if err := proto.Unmarshal(lastEntry, lastPersistedMessage); err != nil {
		ps.Logger.Errorf("Failed unmarshaling last entry from WAL: %v", err)
		return nil, fmt.Errorf("failed unmarshaling last entry from WAL: %w", err)
	}
	if viewChangeMsg := lastPersistedMessage.GetViewChange(); viewChangeMsg != nil {
		ps.Logger.Infof("last entry in WAL is a viewChange message")
		return viewChangeMsg, nil
	}
	return nil, nil
}

// restoredSlot is a proposal in flight read back from the WAL: the pre-prepare this node accepted and the
// prepare it sent (phase PROPOSED), plus the commit it sent when it had a prepare quorum (phase PREPARED).
type restoredSlot struct {
	seq             uint64
	view            uint64
	decisionsInView uint64
	proposal        *types.Proposal
	requests        []types.RequestInfo
	proposed        *protos.ProposedRecord
	commit          *protos.Message // nil when the sequence was not prepared
	// earlierCommit is the commit this node sent for the same proposal before the pre-prepare in proposed, when
	// that pre-prepare has no commit yet: the node prepared the proposal, and then got its pre-prepare again, in the
	// same view or in a later one that the proposal was carried into. The slot is in phase PROPOSED, but the
	// proposal stays prepared in the in-flight data, as it was before the restart.
	earlierCommit *protos.Message
	index         int // of the record with the pre-prepare, in the write ahead log
}

func (r *restoredSlot) phase() Phase {
	if r.commit != nil {
		return PREPARED
	}
	return PROPOSED
}

// lastBroadcastSent is the message the restored slot broadcasts again: its commit when it was prepared,
// its prepare otherwise.
func (r *restoredSlot) lastBroadcastSent() *protos.Message {
	if r.commit != nil {
		return r.commit
	}
	return &protos.Message{Content: &protos.Message_Prepare{Prepare: r.proposed.GetPrepare()}}
}

// prePrepare is the pre-prepare as the leader broadcast it, rebuilt from the record, so that a restored
// leader of a pipelined view can broadcast it again to the followers that missed it.
func (r *restoredSlot) prePrepare() *protos.Message {
	return &protos.Message{Content: &protos.Message_PrePrepare{PrePrepare: r.proposed.GetPrePrepare()}}
}

func (r *restoredSlot) mySig() *types.Signature {
	if r.commit == nil {
		return nil
	}
	sig := r.commit.GetCommit().GetSignature()
	return &types.Signature{ID: sig.GetSigner(), Msg: sig.GetMsg(), Value: sig.GetValue()}
}

// Restore reads the proposals in flight back from the WAL into the view: every pre-prepare, and the commit
// that may follow it, recorded after the last view change boundary and above the application's checkpoint.
//
// The WAL holds, since its last truncation point, the records of the sequences that were open when the
// truncation point was written (the pre-prepare of the lowest open sequence), in the order they were
// written: with a pipeline depth W the pre-prepares and commits of up to W sequences interleave. Restore
// folds them by sequence and keeps the ones that are still in flight:
//   - records before the last new-view or view-change record belong to a view that was abandoned, and the
//     view change decided their fate; they are dropped (D1), except that a commit among them still tells
//     that a proposal which was pre-prepared again after it is prepared (earlierCommit);
//   - a sequence at or below the checkpoint was delivered already (the truncation point is the pre-prepare
//     of the lowest open sequence, which is delivered later, and the restart may fall in between); it is
//     dropped, so that it is neither delivered twice nor counted as in flight;
//   - a sequence above checkpoint+W cannot have been in flight: the WAL is corrupt or the node was restarted
//     with a smaller depth, which is an error;
//   - the proposals in flight are those of the view of the last pre-prepare, which is the view that is restored;
//     a record of another view is dropped with a warning: the node catches up by sync. A proposal carried into
//     that view by a view change keeps the metadata of the view it was proposed in, and doesn't count as a
//     decision in the view (decisionsInView).
//
// A log that ends with new-view or view-change records restores no view, see restoreInFlightBeforeViewRecord.
//
// The truncation rule (a pre-prepare truncates when its sequence is the lowest open one) and the checkpoint
// filter are a pair: the first keeps the WAL short, the second makes what it keeps exact. With a depth of one
// the fold holds one sequence and the result is the one the sequential view restored, except that a stale
// pre-prepare below the checkpoint is now dropped instead of being restored.
func (ps *PersistedState) Restore(v *View) error {
	// Unless we conclude otherwise, we're in a COMMITTED state
	v.Phase = COMMITTED
	v.restored = nil

	entries := ps.Entries
	if len(entries) == 0 {
		ps.Logger.Infof("Nothing to restore")
		return nil
	}

	ps.Logger.Infof("WAL contains %d entries", len(entries))
	ps.setRecordsSinceBoundary(len(entries))

	lastEntry := entries[len(entries)-1]
	lastPersistedMessage := &protos.SavedMessage{}
	if err := proto.Unmarshal(lastEntry, lastPersistedMessage); err != nil {
		ps.Logger.Errorf("Failed unmarshaling last entry from WAL: %v", err)
		return fmt.Errorf("failed unmarshaling last entry from WAL: %w", err)
	}

	switch {
	case lastPersistedMessage.GetNewView() != nil:
		ps.Logger.Infof("last entry in WAL is a newView record")
		return ps.restoreInFlightBeforeViewRecord(v)
	case lastPersistedMessage.GetViewChange() != nil:
		ps.Logger.Infof("last entry in WAL is a viewChange message")
		return ps.restoreInFlightBeforeViewRecord(v)
	case lastPersistedMessage.GetProposedRecord() == nil && lastPersistedMessage.GetCommit() == nil:
		return fmt.Errorf("unrecognized record: %v", lastPersistedMessage)
	}

	records, err := ps.unmarshalRecords(entries)
	if err != nil {
		return err
	}
	restored, err := ps.inFlightSlots(records, v)
	if err != nil {
		return err
	}
	if len(restored) == 0 {
		ps.Logger.Infof("Every proposal in the WAL was delivered already, nothing in flight to restore")
		return nil
	}

	for _, r := range restored {
		r.requests = v.Verifier.RequestsFromProposal(*r.proposal)
		v.recordPrePrepareBegin(r.seq)
		ps.storeRestored(r)
		ps.Logger.Infof("Restored proposal with sequence %d", r.seq)
	}
	lowest := restored[0]
	v.restored = restored
	v.restoredCount = uint64(len(restored))
	v.Phase = lowest.phase()
	v.Number = lowest.view
	v.ProposalSequence = lowest.seq
	v.DecisionsInView = lowest.decisionsInView
	ps.Logger.Infof("Restored %d proposals in flight, sequences %d to %d", len(restored), lowest.seq, restored[len(restored)-1].seq)
	return nil
}

// inFlightSlots returns the proposals in flight in the given records, which end with a pre-prepare or a commit:
// the ones after the last new-view or view-change record, lowest sequence first.
func (ps *PersistedState) inFlightSlots(records []*protos.SavedMessage, v *View) ([]*restoredSlot, error) {
	start, boundary := lastBoundary(records)
	slots, err := foldSlots(records, start)
	if err != nil {
		return nil, err
	}
	restored, err := ps.filterInFlight(slots, boundary, v)
	if err != nil {
		return nil, err
	}
	restored = ps.validateRestored(restored, v)
	for _, r := range restored {
		if r.commit == nil {
			r.earlierCommit = earlierCommit(records, r)
		}
	}
	return restored, nil
}

// storeRestored stores the restored proposal in the in-flight data, as prepared if it was.
func (ps *PersistedState) storeRestored(r *restoredSlot) {
	if r.commit == nil && r.earlierCommit != nil {
		// As when the records were written: the proposal was stored and prepared in the view of that commit, and
		// stayed prepared when its pre-prepare was stored again.
		ps.InFlightProposal.StoreProposalIn(r.earlierCommit.GetCommit().GetView(), r.seq, *r.proposal)
		ps.storePrepared(r.earlierCommit)
	}
	ps.storeProposal(r.proposed)
	if r.commit != nil {
		ps.storePrepared(r.commit)
	}
}

// earlierCommit returns the commit record before the pre-prepare of the restored slot for the same sequence and
// proposal, or nil if there is none. The pre-prepare of a proposal that is already prepared doesn't truncate the
// write ahead log, so the commit that proved it prepared stays before it, also across a view change.
func earlierCommit(records []*protos.SavedMessage, r *restoredSlot) *protos.Message {
	digest := r.proposal.Digest()
	for j := r.index - 1; j >= 0; j-- {
		commitMsg := records[j].GetCommit()
		if commit := commitMsg.GetCommit(); commit != nil && commit.GetSeq() == r.seq && commit.GetDigest() == digest {
			return commitMsg
		}
	}
	return nil
}

// restoreInFlightBeforeViewRecord handles a WAL that ends with new-view or view-change records: the node was
// taking part in a view change, or had just installed a view, when it stopped. The view records define where
// the node is, so the view itself is not restored: its phase, number and sequence stay as they are. The proposals
// the node had in flight before those records are still the evidence it owes a view change (a prepared proposal of
// this node may be one of the f+1 that protect a value some node committed, rule S2), so they are restored into the
// in-flight data, for the view data this node sends to report them, as it would have without the restart.
//
// With a depth of one the last proposal before the view records is restored, whatever its view, also before a
// new-view record. With a deeper pipeline the rules are those of restoreWindowBeforeViewChange.
func (ps *PersistedState) restoreInFlightBeforeViewRecord(v *View) error {
	records, err := ps.unmarshalRecords(ps.Entries)
	if err != nil {
		return err
	}
	if v.depth() > 1 {
		return ps.restoreWindowBeforeViewChange(records, v)
	}
	for len(records) > 0 {
		last := records[len(records)-1]
		if last.GetNewView() == nil && last.GetViewChange() == nil {
			break
		}
		records = records[:len(records)-1]
	}
	if len(records) == 0 {
		return nil
	}

	restored, err := ps.inFlightSlots(records, v)
	if err != nil {
		return beforeViewRecordError(err, v)
	}
	if len(restored) == 0 {
		ps.Logger.Infof("Nothing in flight before the view records")
		return nil
	}
	for _, r := range restored {
		ps.storeRestored(r)
	}
	ps.Logger.Infof("Restored the proposal in flight with sequence %d of view %d into the in-flight data, for the next view change",
		restored[0].seq, restored[0].view)
	return nil
}

// restoreWindowBeforeViewChange is restoreInFlightBeforeViewRecord with a pipeline depth above one. A log that
// ends with a new-view record restores nothing. A log that ends with view-change records restores the proposals
// of the view the node was leaving when it wrote the first of them, which that record names in next_view: the
// ones after the last view record before it. A proposal of another view is dropped with a warning.
func (ps *PersistedState) restoreWindowBeforeViewChange(records []*protos.SavedMessage, v *View) error {
	end := len(records)
	for end > 0 && records[end-1].GetViewChange() != nil {
		end--
	}
	if end == len(records) {
		return nil // a new-view record is last
	}
	leaving := boundaryView{found: true, strict: true, view: records[end].GetViewChange().GetNextView()}
	records = records[:end]

	start, _ := lastBoundary(records)
	slots, err := foldSlots(records, start)
	if err != nil {
		return err
	}
	restored, err := ps.filterInFlight(slots, leaving, v)
	if err != nil {
		return err
	}
	restored = ps.validateRestored(restored, v)
	if len(restored) == 0 {
		ps.Logger.Infof("Nothing in flight before the viewChange record")
		return nil
	}
	for _, r := range restored {
		if r.commit == nil {
			r.earlierCommit = earlierCommit(records, r)
		}
		ps.storeRestored(r)
	}
	ps.Logger.Infof("Restored %d proposals in flight of view %d into the in-flight data, sequences %d to %d, for the view change in progress",
		len(restored), leaving.view, restored[0].seq, restored[len(restored)-1].seq)
	return nil
}

// validateRestored checks that every restored record is evidence about the proposal it is filed under: the
// proposal's metadata names the record's sequence, and the record's view or an earlier one that the proposal was
// carried from, and the commit, when there is one, is this node's
// commit of that very proposal (same view and sequence, the proposal's digest). A proposal whose metadata does
// not match ends the restore there (it and what follows are dropped); a commit that does not match is dropped,
// leaving the proposal in phase PROPOSED. Both are logged: the WAL is this node's own, so they signal damage.
func (ps *PersistedState) validateRestored(restored []*restoredSlot, v *View) []*restoredSlot {
	for i, r := range restored {
		md := &protos.ViewMetadata{}
		// With a depth of one the sequence in the metadata is not checked, as before: there is a single proposal,
		// which is the one of the last records.
		if err := proto.Unmarshal(r.proposal.Metadata, md); err != nil || md.GetViewId() > r.view || (v.depth() > 1 && md.GetLatestSequence() != r.seq) {
			ps.Logger.Warnf("Dropping the proposal with sequence %d and what follows from the restore: its metadata names view %d sequence %d, the record view %d",
				r.seq, md.GetViewId(), md.GetLatestSequence(), r.view)
			return restored[:i]
		}
		if r.commit == nil {
			continue
		}
		cmt := r.commit.GetCommit()
		switch {
		case cmt.GetView() != r.view || cmt.GetSeq() != r.seq:
			ps.Logger.Warnf("Dropping the commit of sequence %d from the restore: it names view %d sequence %d", r.seq, cmt.GetView(), cmt.GetSeq())
			r.commit = nil
		case cmt.GetDigest() != "" && cmt.GetDigest() != r.proposal.Digest():
			ps.Logger.Warnf("Dropping the commit of sequence %d from the restore: its digest is not the proposal's", r.seq)
			r.commit = nil
		case v.SelfID != 0 && cmt.GetSignature().GetSigner() != v.SelfID:
			ps.Logger.Warnf("Dropping the commit of sequence %d from the restore: it was signed by %d, not by this node %d", r.seq, cmt.GetSignature().GetSigner(), v.SelfID)
			r.commit = nil
		}
	}
	return restored
}

// boundaryView is the view of the last new-view or view-change record, when there is one. A strict boundary
// names the view the proposals in flight must be of.
type boundaryView struct {
	found  bool
	strict bool
	view   uint64
}

// unmarshalRecords decodes the WAL; every record must decode and be of a known kind.
func (ps *PersistedState) unmarshalRecords(entries [][]byte) ([]*protos.SavedMessage, error) {
	records := make([]*protos.SavedMessage, 0, len(entries))
	for i, entry := range entries {
		record := &protos.SavedMessage{}
		if err := proto.Unmarshal(entry, record); err != nil {
			ps.Logger.Errorf("Failed unmarshaling entry %d of %d from WAL: %v", i+1, len(entries), err)
			return nil, fmt.Errorf("failed unmarshaling entry %d of %d from WAL: %w", i+1, len(entries), err)
		}
		if record.GetNewView() == nil && record.GetViewChange() == nil && record.GetProposedRecord() == nil && record.GetCommit() == nil {
			return nil, fmt.Errorf("unrecognized record: %v", record)
		}
		records = append(records, record)
	}
	return records, nil
}

// lastBoundary returns the index after the last new-view or view-change record, with that record's view.
func lastBoundary(records []*protos.SavedMessage) (int, boundaryView) {
	for i := range slices.Backward(records) {
		if newView := records[i].GetNewView(); newView != nil {
			return i + 1, boundaryView{found: true, view: newView.GetViewId()}
		}
		if viewChange := records[i].GetViewChange(); viewChange != nil {
			return i + 1, boundaryView{found: true, view: viewChange.GetNextView()}
		}
	}
	return 0, boundaryView{}
}

// commitWithoutPrePrepareError is the error of a write ahead log with a commit of a sequence it has no pre-prepare of.
type commitWithoutPrePrepareError struct {
	seq uint64
}

func (e *commitWithoutPrePrepareError) Error() string {
	return fmt.Sprintf("the WAL holds a commit of sequence %d, but expected to also have a matching pre-prepare", e.seq)
}

// aheadOfCheckpointError is the error of a write ahead log with a proposal further above the checkpoint than the
// pipeline depth allows.
type aheadOfCheckpointError struct {
	seq, checkpoint, depth uint64
}

func (e *aheadOfCheckpointError) Error() string {
	return fmt.Sprintf("last proposal sequence persisted into WAL is %d which is greater than last committed sequence %d plus the pipeline depth %d: "+
		"either the WAL is corrupt or PipelineDepthMax is smaller than it was when the node stopped; raise it to at least its previous value or clear the WAL", e.seq, e.checkpoint, e.depth)
}

// beforeViewRecordError returns the given error of a restore of the proposals in flight before a view record, worded
// for that case: there the view is not restored, and its sequence is the one the proposal is checked against.
func beforeViewRecordError(err error, v *View) error {
	if _, ok := errors.AsType[*commitWithoutPrePrepareError](err); ok {
		return errors.New("commit record has no preceding pre-prepare")
	}
	if ahead, ok := errors.AsType[*aheadOfCheckpointError](err); ok && ahead.depth == 1 {
		return fmt.Errorf("last proposal sequence persisted into WAL is %d which is greater than last committed sequence is %d", ahead.seq, v.ProposalSequence)
	}
	return err
}

// foldSlots groups the pre-prepare and commit records from the given index on by sequence, in the order of the
// sequences. A later pre-prepare of a sequence replaces the earlier one, with its commit. A commit of a sequence
// with no pre-prepare is an error when it is the last record.
func foldSlots(records []*protos.SavedMessage, start int) ([]*restoredSlot, error) {
	bySeq := make(map[uint64]*restoredSlot)
	for i := start; i < len(records); i++ {
		record := records[i]
		if proposed := record.GetProposedRecord(); proposed != nil {
			prePrepare := proposed.GetPrePrepare()
			if prePrepare == nil {
				return nil, errors.New("proposed record has no pre-prepare")
			}
			prop := prePrepare.GetProposal()
			md := &protos.ViewMetadata{}
			if err := proto.Unmarshal(prop.GetMetadata(), md); err != nil {
				return nil, fmt.Errorf("failed to unmarshal the metadata of the proposal with sequence %d: %w", prePrepare.GetSeq(), err)
			}
			proposal := proposalFromProto(prop)
			bySeq[prePrepare.GetSeq()] = &restoredSlot{
				seq:             prePrepare.GetSeq(),
				view:            prePrepare.GetView(),
				decisionsInView: decisionsInView(prePrepare, md),
				proposal:        &proposal,
				proposed:        proposed,
				index:           i,
			}
			continue
		}
		commitMsg := record.GetCommit()
		seq := commitMsg.GetCommit().GetSeq()
		slot, exists := bySeq[seq]
		if !exists {
			if i < len(records)-1 {
				// Not what the node did last: the records after it tell where the node is, as they did when only
				// the last records were looked at.
				continue
			}
			return nil, &commitWithoutPrePrepareError{seq: seq}
		}
		slot.commit = commitMsg
	}
	slots := make([]*restoredSlot, 0, len(bySeq))
	for _, slot := range bySeq {
		slots = append(slots, slot)
	}
	slices.SortFunc(slots, func(a, b *restoredSlot) int { return cmp.Compare(a.seq, b.seq) })
	return slots, nil
}

// filterInFlight keeps the slots that are still in flight: above the checkpoint, within the pipeline
// depth above it, contiguous, and of the view of the lowest of them, which is the view the node was in: a later
// view proposes the lowest open sequence again, be it carried or new, before any other. The view is the one of the
// boundary instead if that is a later view, which no record after it should be of, or if the boundary is strict.
func (ps *PersistedState) filterInFlight(slots []*restoredSlot, boundary boundaryView, v *View) ([]*restoredSlot, error) {
	checkpoint, known := ps.checkpointSequence(v)
	depth := v.depth()

	inFlight := make([]*restoredSlot, 0, len(slots))
	for _, slot := range slots {
		if known && slot.seq <= checkpoint {
			ps.Logger.Infof("Last proposal with sequence %d has been safely committed", slot.seq)
			continue
		}
		if known && slot.seq > checkpoint+depth {
			err := &aheadOfCheckpointError{seq: slot.seq, checkpoint: checkpoint, depth: depth}
			ps.Logger.Errorf("Failed recovery: %s", err)
			return nil, err
		}
		inFlight = append(inFlight, slot)
	}
	if len(inFlight) == 0 {
		return nil, nil
	}

	view := inFlight[0].view
	if boundary.found && (boundary.strict || boundary.view > view) {
		view = boundary.view
	}
	kept := make([]*restoredSlot, 0, len(inFlight))
	droppedForView := false
	for _, slot := range inFlight {
		if slot.view != view {
			ps.Logger.Warnf("Dropping the proposal with sequence %d of view %d from the restore: the WAL continues view %d", slot.seq, slot.view, view)
			droppedForView = true
			continue
		}
		kept = append(kept, slot)
	}
	if droppedForView {
		// What was dropped may have left a gap; the proposals of the view that are still contiguous from the
		// checkpoint are kept, the rest is dropped too: the node catches up on them by sync.
		contiguous := kept[:0]
		for i, slot := range kept {
			if (known && i == 0 && slot.seq != checkpoint+1) || (i > 0 && slot.seq != kept[i-1].seq+1) {
				ps.Logger.Warnf("Dropping the proposal with sequence %d and what follows from the restore: it does not continue the delivered sequences", slot.seq)
				break
			}
			contiguous = append(contiguous, slot)
		}
		return contiguous, nil
	}
	for i := 1; i < len(kept); i++ {
		if kept[i].seq != kept[i-1].seq+1 {
			return nil, fmt.Errorf("the proposals in flight in the WAL are not contiguous: sequence %d follows %d", kept[i].seq, kept[i-1].seq)
		}
	}
	if known && len(kept) > 0 && kept[0].seq != checkpoint+1 {
		return nil, fmt.Errorf("the lowest proposal in flight in the WAL has sequence %d but the last committed sequence is %d", kept[0].seq, checkpoint)
	}
	return kept, nil
}

// checkpointSequence is the sequence of the last proposal the application delivered, from the checkpoint
// when the view has one, else from the sequence the controller started the view with (checkpoint+1).
// It is unknown when neither is set, which only tests do.
func (ps *PersistedState) checkpointSequence(v *View) (seq uint64, known bool) {
	if v.RetrieveCheckpoint != nil {
		if prop, _ := v.RetrieveCheckpoint(); len(prop.GetMetadata()) > 0 {
			md := &protos.ViewMetadata{}
			if err := proto.Unmarshal(prop.GetMetadata(), md); err == nil {
				return md.GetLatestSequence(), true
			}
		}
	}
	if v.ProposalSequence > 0 {
		return v.ProposalSequence - 1, true
	}
	return 0, false
}
