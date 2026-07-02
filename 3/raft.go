// 3
package raft

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

const None uint64 = 0

const LocalAppendThread uint64 = math.MaxUint64

const LocalApplyThread uint64 = math.MaxUint64 - 1

const noLimit = math.MaxUint64

var ErrProposalDropped = errors.New("raft proposal dropped")

type lockedRand struct {
	mu sync.Mutex
}

func (r *lockedRand) Intn(n int) int {
	r.mu.Lock()
	v, _ := rand.Int(rand.Reader, big.NewInt(int64(n)))
	r.mu.Unlock()
	return int(v.Int64())
}

var globalRand *lockedRand = &lockedRand{}

type CampaignType string

const (
	campaignPreElection CampaignType = "CampaignPreElection"
	campaignElection    CampaignType = "CampaignElection"
	campaignTransfer    CampaignType = "CampaignTransfer"
)

type StateType uint64

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate
	numStates
)

func (st StateType) String() string {
	names := []string{
		"StateFollower",
		"StateCandidate",
		"StateLeader",
		"StatePreCandidate",
	}
	if st < numStates {
		return names[st]
	}
	return fmt.Sprintf("StateType(%d) outside %s", st, strings.Join(names, ","))
}

type ReadOnlyOption int

const (
	ReadOnlySafe ReadOnlyOption = iota
	ReadOnlyLeaseBased
)

type Config struct {
	ID uint64

	ElectionTick  int
	HeartbeatTick int

	Storage Storage

	Applied uint64

	AsyncStorageWrites bool

	MaxSizePerMsg               uint64
	MaxCommittedSizePerReady    uint64
	MaxUncommittedEntriesSize   uint64
	MaxInflightMsgs             int
	MaxInflightBytes            uint64
	CheckQuorum                 bool
	PreVote                     bool
	ReadOnlyOption              ReadOnlyOption
	Logger                      Logger
	DisableProposalForwarding   bool
	DisableConfChangeValidation bool
	StepDownOnRemoval           bool
	TraceLogger                 TraceLogger
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: Config.ID must be non-zero")
	}
	if IsLocalMsgTarget(c.ID) {
		return fmt.Errorf("raft: Config.ID %d is a local pseudo target", c.ID)
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: HeartbeatTick must be positive")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: ElectionTick must be greater than HeartbeatTick")
	}
	if c.Storage == nil {
		return errors.New("raft: Storage must not be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		return errors.New("raft: MaxInflightMsgs must be positive")
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1024 * 1024
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = c.MaxSizePerMsg
	}
	if c.MaxUncommittedEntriesSize == 0 {
		c.MaxUncommittedEntriesSize = noLimit
	}
	if c.MaxInflightBytes == 0 {
		c.MaxInflightBytes = noLimit
	}
	if c.MaxInflightBytes != noLimit && c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("raft: MaxInflightBytes must be at least MaxSizePerMsg")
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("raft: ReadOnlyLeaseBased requires CheckQuorum")
	}
	if c.Logger == nil {
		c.Logger = getLogger()
	}
	return nil
}

type raft struct {
	id uint64

	Term uint64
	Vote uint64

	readStates []ReadState

	raftLog *raftLog

	maxMsgSize         entryEncodingSize
	maxUncommittedSize entryPayloadSize

	trk tracker.ProgressTracker

	state     StateType
	isLearner bool

	msgs            []*pb.Message
	msgsAfterAppend []*pb.Message

	lead           uint64
	leadTransferee uint64

	pendingConfIndex uint64

	disableConfChangeValidation bool

	uncommittedSize entryPayloadSize

	readOnly *readOnly

	electionElapsed  int
	heartbeatElapsed int

	checkQuorum bool
	preVote     bool

	heartbeatTimeout          int
	electionTimeout           int
	randomizedElectionTimeout int
	disableProposalForwarding bool
	stepDownOnRemoval         bool

	tick func()
	step stepFunc

	logger Logger

	pendingReadIndexMessages []*pb.Message

	traceLogger TraceLogger
}

type stepFunc func(r *raft, m *pb.Message) error

func newRaft(c *Config) *raft {
	if err := c.validate(); err != nil {
		panic(err)
	}

	raftLog := newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady))
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	cs = pb.EnsureConfState(cs)

	r := &raft{
		id:                          c.ID,
		raftLog:                     raftLog,
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		trk:                         tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes),
		lead:                        None,
		leadTransferee:              None,
		checkQuorum:                 c.CheckQuorum,
		preVote:                     c.PreVote,
		heartbeatTimeout:            c.HeartbeatTick,
		electionTimeout:             c.ElectionTick,
		disableProposalForwarding:   c.DisableProposalForwarding,
		disableConfChangeValidation: c.DisableConfChangeValidation,
		stepDownOnRemoval:           c.StepDownOnRemoval,
		logger:                      c.Logger,
		readOnly:                    newReadOnly(c.ReadOnlyOption),
		traceLogger:                 c.TraceLogger,
	}

	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		panic(err)
	}
	r.switchToConfig(cfg, prs)
	assertConfStatesEquivalent(r.logger, cs, r.trk.ConfState())

	if !IsEmptyHardState(hs) {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		r.raftLog.appliedTo(c.Applied, 0)
	}

	r.becomeFollower(r.Term, None)
	traceInitState(r)
	return r
}

func (r *raft) hasLeader() bool {
	return r.lead != None
}

func (r *raft) softState() SoftState {
	return SoftState{Lead: r.lead, RaftState: r.state}
}

func (r *raft) hardState() *pb.HardState {
	return &pb.HardState{
		Term:   new(r.Term),
		Vote:   new(r.Vote),
		Commit: new(r.raftLog.committed),
	}
}

func (r *raft) send(m *pb.Message) {
	if m.GetFrom() == None {
		m.From = new(r.id)
	}

	switch m.GetType() {
	case pb.MsgVote, pb.MsgVoteResp:
		if m.GetTerm() == 0 {
			m.Term = new(r.Term)
		}
	case pb.MsgPreVote, pb.MsgPreVoteResp:
		if m.GetTerm() == 0 {
			term := r.Term + 1
			m.Term = new(term)
		}
	case pb.MsgProp, pb.MsgReadIndex:
	default:
		if m.GetTerm() == 0 {
			m.Term = new(r.Term)
		}
	}

	traceSendMessage(r, m)

	switch m.GetType() {
	case pb.MsgAppResp, pb.MsgVoteResp, pb.MsgPreVoteResp:
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
	default:
		r.msgs = append(r.msgs, m)
	}
}

func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.trk.Progress[to]
	if pr == nil {
		return false
	}
	forceEmpty := pr.IsPaused() && sendIfEmpty && pr.State == tracker.StateReplicate
	if pr.IsPaused() && !forceEmpty {
		return false
	}

	next := pr.Next
	lastIndex := r.raftLog.lastIndex()
	if next == 0 {
		next = 1
	}

	var ents []*pb.Entry
	if !forceEmpty {
		var err error
		ents, err = r.raftLog.entries(next, r.maxMsgSize)
		if err != nil {
			if errors.Is(err, ErrCompacted) {
				return r.maybeSendSnapshot(to, pr)
			}
			if errors.Is(err, ErrUnavailable) {
				return false
			}
			r.logger.Panicf("failed to read entries from %d: %v", next, err)
		}
	}

	if len(ents) == 0 {
		if !sendIfEmpty && !pr.CanBumpCommit(r.raftLog.committed) {
			return false
		}
		if !sendIfEmpty && pr.Match >= r.raftLog.committed {
			return false
		}
	}

	if next > lastIndex+1 {
		return false
	}

	prevIndex := next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil {
		if errors.Is(err, ErrCompacted) {
			return r.maybeSendSnapshot(to, pr)
		}
		r.logger.Panicf("failed to read term at %d: %v", prevIndex, err)
	}

	m := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		To:      new(to),
		Index:   new(prevIndex),
		LogTerm: new(prevTerm),
		Entries: ents,
		Commit:  new(r.raftLog.committed),
	}
	r.send(m)
	pr.SentEntries(len(ents), uint64(payloadsSize(ents)))
	pr.SentCommit(r.raftLog.committed)
	return true
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	snap, err := r.raftLog.snapshot()
	if err != nil {
		if errors.Is(err, ErrSnapshotTemporarilyUnavailable) {
			r.logger.Debugf("snapshot for %d is temporarily unavailable", to)
			return false
		}
		r.logger.Panicf("failed to get snapshot for %d: %v", to, err)
	}
	snap = pb.EnsureSnapshot(snap)
	meta := snap.GetMetadata()
	if meta.GetIndex() == 0 {
		return false
	}

	pr.BecomeSnapshot(meta.GetIndex())
	r.send(&pb.Message{
		Type:     pb.MsgSnap.Enum(),
		To:       new(to),
		Snapshot: snap,
	})
	return true
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	pr := r.trk.Progress[to]
	if pr == nil {
		return
	}
	commit := r.raftLog.committed
	if commit > pr.Match {
		commit = pr.Match
	}
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeat.Enum(),
		To:      new(to),
		Commit:  new(commit),
		Context: ctx,
	})
	pr.SentCommit(commit)
}

func (r *raft) bcastAppend() {
	for _, id := range r.sortedPeerIDs() {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	for _, id := range r.sortedPeerIDs() {
		if id != r.id {
			r.sendHeartbeat(id, ctx)
		}
	}
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	r.raftLog.appliedTo(index, size)
	if index > oldApplied {
		var appliedPayload entryPayloadSize
		err := r.raftLog.scan(oldApplied+1, index+1, r.raftLog.maxApplyingEntsSize, func(ents []*pb.Entry) error {
			appliedPayload += payloadsSize(ents)
			return nil
		})
		if err == nil {
			r.reduceUncommittedSize(appliedPayload)
		}
	}
	if r.state == StateLeader && r.trk.Config.AutoLeave && r.pendingConfIndex != 0 && index >= r.pendingConfIndex {
		m, err := confChangeToMsg(nil)
		if err != nil {
			r.logger.Panicf("failed to create auto-leave conf change: %v", err)
		}
		if err := r.Step(m); err != nil && !errors.Is(err, ErrProposalDropped) {
			r.logger.Panicf("failed to propose auto-leave conf change: %v", err)
		}
	}
}

func (r *raft) appliedSnap(snap *pb.Snapshot) {
	snap = pb.EnsureSnapshot(snap)
	index := snap.GetMetadata().GetIndex()
	if index == 0 {
		return
	}
	r.raftLog.stableSnapTo(index)
	r.raftLog.appliedTo(index, 0)
}

func (r *raft) maybeCommit() bool {
	committed := r.trk.Committed()
	if r.raftLog.maybeCommit(entryID{term: r.Term, index: committed}) {
		traceCommit(r)
		return true
	}
	return false
}

func (r *raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.abortLeaderTransfer()
	r.trk.ResetVotes()

	last := r.raftLog.lastIndex()
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		isLearner := pr.IsLearner
		*pr = tracker.Progress{
			Match:     0,
			Next:      last + 1,
			Inflights: tracker.NewInflights(r.trk.MaxInflight, r.trk.MaxInflightBytes),
			IsLearner: isLearner,
		}
		if id == r.id {
			pr.Match = last
		}
	})

	r.pendingConfIndex = 0
	r.uncommittedSize = 0
	r.readOnly = newReadOnly(r.readOnly.option)
}

func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool) {
	if !r.increaseUncommittedSize(es) {
		return false
	}

	li := r.raftLog.lastIndex()
	ents := make([]*pb.Entry, 0, len(es))
	for i, e := range es {
		ne := proto.Clone(e).(*pb.Entry)
		index := li + 1 + uint64(i)
		ne.Term = new(r.Term)
		ne.Index = new(index)
		ents = append(ents, ne)
	}

	last := r.raftLog.append(ents...)
	traceReplicate(r, ents...)
	r.send(&pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		To:    new(r.id),
		Index: new(last),
	})
	return true
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.pastElectionTimeout() {
		r.electionElapsed = 0
		if r.preVote {
			r.hup(campaignPreElection)
		} else {
			r.hup(campaignElection)
		}
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++

	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			_ = r.Step(&pb.Message{Type: pb.MsgCheckQuorum.Enum(), From: new(r.id)})
		}
		if r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}

	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		_ = r.Step(&pb.Message{Type: pb.MsgBeat.Enum(), From: new(r.id)})
	}
}

func (r *raft) becomeFollower(term uint64, lead uint64) {
	r.step = stepFollower
	r.tick = r.tickElection
	r.reset(term)
	r.state = StateFollower
	r.lead = lead
	traceBecomeFollower(r)
}

func (r *raft) becomeCandidate() {
	r.step = stepCandidate
	r.tick = r.tickElection
	r.reset(r.Term + 1)
	r.state = StateCandidate
	r.Vote = r.id
	traceBecomeCandidate(r)
}

func (r *raft) becomePreCandidate() {
	r.step = stepCandidate
	r.tick = r.tickElection
	r.reset(r.Term)
	r.state = StatePreCandidate
	traceBecomeCandidate(r)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		r.logger.Panicf("invalid transition from follower to leader")
	}
	r.step = stepLeader
	r.tick = r.tickHeartbeat
	r.reset(r.Term)
	r.state = StateLeader
	r.lead = r.id
	if pr := r.trk.Progress[r.id]; pr != nil {
		pr.BecomeReplicate()
		pr.RecentActive = true
	}
	traceBecomeLeader(r)
	if !r.appendEntry(&pb.Entry{Type: pb.EntryNormal.Enum()}) {
		r.logger.Panicf("leader failed to append empty entry")
	}
	r.bcastAppend()
}

func (r *raft) hup(t CampaignType) {
	if r.state == StateLeader {
		return
	}
	if !r.promotable() {
		return
	}
	if r.hasUnappliedConfChanges() {
		return
	}
	r.campaign(t)
}

func (r *raft) hasUnappliedConfChanges() bool {
	if r.raftLog.applied >= r.raftLog.committed {
		return false
	}
	found := false
	err := r.raftLog.scan(r.raftLog.applied+1, r.raftLog.committed+1, r.raftLog.maxApplyingEntsSize, func(ents []*pb.Entry) error {
		for _, e := range ents {
			switch e.GetType() {
			case pb.EntryConfChange, pb.EntryConfChangeV2:
				found = true
				return errors.New("found unapplied config change")
			}
		}
		return nil
	})
	return found || err != nil
}

func (r *raft) campaign(t CampaignType) {
	var voteMsg pb.MessageType
	var term uint64
	ctx := []byte(nil)

	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = pb.MsgPreVote
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = pb.MsgVote
		term = r.Term
		if t == campaignTransfer {
			ctx = []byte(campaignTransfer)
		}
	}

	reject := false
	respType := voteRespMsgType(voteMsg)
	r.send(&pb.Message{
		Type:   respType.Enum(),
		To:     new(r.id),
		From:   new(r.id),
		Term:   new(term),
		Reject: new(reject),
	})

	last := r.raftLog.lastEntryID()
	for _, id := range r.sortedPeerIDs() {
		if id == r.id {
			continue
		}
		pr := r.trk.Progress[id]
		if pr == nil || pr.IsLearner {
			continue
		}
		r.send(&pb.Message{
			Type:    voteMsg.Enum(),
			To:      new(id),
			Term:    new(term),
			Index:   new(last.index),
			LogTerm: new(last.term),
			Context: ctx,
		})
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	r.trk.RecordVote(id, v)
	return r.trk.TallyVotes()
}

func (r *raft) Step(m *pb.Message) error {
	traceReceiveMessage(r, m)

	switch m.GetType() {
	case pb.MsgHup:
		if r.preVote {
			r.hup(campaignPreElection)
		} else {
			r.hup(campaignElection)
		}
		return nil
	case pb.MsgStorageAppendResp:
		if ents := m.GetEntries(); len(ents) > 0 {
			last := ents[len(ents)-1]
			r.raftLog.stableTo(entryID{term: last.GetTerm(), index: last.GetIndex()})
		}
		if snap := m.GetSnapshot(); !IsEmptySnap(snap) {
			snap = pb.EnsureSnapshot(snap)
			r.raftLog.stableSnapTo(snap.GetMetadata().GetIndex())
		}
		if len(r.msgsAfterAppend) > 0 {
			r.msgs = append(r.msgs, r.msgsAfterAppend...)
			r.msgsAfterAppend = nil
		}
		return nil
	case pb.MsgStorageApplyResp:
		if snap := m.GetSnapshot(); !IsEmptySnap(snap) {
			r.appliedSnap(snap)
		} else if m.GetIndex() != 0 {
			r.appliedTo(m.GetIndex(), 0)
		}
		return nil
	}

	if m.GetTerm() > r.Term {
		switch m.GetType() {
		case pb.MsgVote, pb.MsgPreVote:
			force := bytes.Equal(m.GetContext(), []byte(campaignTransfer))
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if inLease && !force {
				return nil
			}
		}
		if m.GetType() == pb.MsgPreVote || (m.GetType() == pb.MsgPreVoteResp && !m.GetReject()) {
			// PreVote probes do not update the local term.
		} else {
			lead := None
			switch m.GetType() {
			case pb.MsgApp, pb.MsgHeartbeat, pb.MsgSnap:
				lead = m.GetFrom()
			}
			r.becomeFollower(m.GetTerm(), lead)
		}
	} else if m.GetTerm() < r.Term && m.GetTerm() != 0 {
		switch m.GetType() {
		case pb.MsgVote, pb.MsgPreVote:
			typ := voteRespMsgType(m.GetType())
			reject := true
			r.send(&pb.Message{
				Type:   typ.Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(reject),
			})
		case pb.MsgApp:
			reject := true
			hint := r.raftLog.lastIndex()
			r.send(&pb.Message{
				Type:       pb.MsgAppResp.Enum(),
				To:         new(m.GetFrom()),
				Term:       new(r.Term),
				Index:      new(m.GetIndex()),
				Reject:     new(reject),
				RejectHint: new(hint),
			})
		}
		return nil
	}

	switch m.GetType() {
	case pb.MsgVote, pb.MsgPreVote:
		return r.handleVoteRequest(m)
	}

	return r.step(r, m)
}

func stepLeader(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgBeat:
		r.bcastHeartbeat()
	case pb.MsgCheckQuorum:
		if !r.trk.QuorumActive() {
			r.becomeFollower(r.Term, None)
			return nil
		}
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if id == r.id {
				pr.RecentActive = true
				return
			}
			pr.RecentActive = false
		})
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			return ErrProposalDropped
		}
		if _, ok := r.trk.Progress[r.id]; !ok {
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			return ErrProposalDropped
		}

		entries := m.GetEntries()
		var pending uint64
		for i, e := range entries {
			switch e.GetType() {
			case pb.EntryConfChange, pb.EntryConfChangeV2:
				if r.pendingConfIndex != 0 || pending != 0 {
					return ErrProposalDropped
				}
				cc, err := r.decodeConfChange(e)
				if err != nil {
					return err
				}
				if !r.disableConfChangeValidation {
					if err := r.validateConfChange(cc); err != nil {
						return err
					}
				}
				pending = r.raftLog.lastIndex() + 1 + uint64(i)
			}
		}
		if !r.appendEntry(entries...) {
			return ErrProposalDropped
		}
		if pending != 0 {
			r.pendingConfIndex = pending
		}
		r.bcastAppend()
	case pb.MsgAppResp:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			return nil
		}
		pr.RecentActive = true
		if m.GetReject() {
			hint := m.GetRejectHint()
			if m.GetLogTerm() != 0 && pr.Match <= hint {
				hint, _ = r.raftLog.findConflictByTerm(hint, m.GetLogTerm())
			}
			if pr.MaybeDecrTo(m.GetIndex(), hint) {
				pr.BecomeProbe()
				r.sendAppend(m.GetFrom())
			}
			return nil
		}

		if pr.State == tracker.StateReplicate && pr.Inflights != nil {
			pr.Inflights.FreeLE(m.GetIndex())
		}
		updated := pr.MaybeUpdate(m.GetIndex())
		if pr.State == tracker.StateProbe && (updated || pr.Match == m.GetIndex()) {
			pr.BecomeReplicate()
		}
		if updated {
			if r.maybeCommit() {
				releasePendingReadIndexMessages(r)
				r.bcastAppend()
			}
		}
		if r.leadTransferee == m.GetFrom() && pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(m.GetFrom())
		}
		for r.maybeSendAppend(m.GetFrom(), false) {
		}
		if pr.CanBumpCommit(r.raftLog.committed) {
			r.maybeSendAppend(m.GetFrom(), true)
		}
	case pb.MsgHeartbeatResp:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			return nil
		}
		pr.RecentActive = true
		pr.MsgAppFlowPaused = false
		if pr.Match < r.raftLog.lastIndex() || pr.State == tracker.StateProbe {
			r.sendAppend(m.GetFrom())
		} else if pr.CanBumpCommit(r.raftLog.committed) {
			r.maybeSendAppend(m.GetFrom(), true)
		}
		if r.readOnly.option == ReadOnlySafe && len(m.GetContext()) != 0 {
			r.readOnly.recvAck(m.GetFrom(), m.GetContext())
			rss := r.readOnly.maybeAdvance(r.trk.Voters)
			for _, rs := range rss {
				if resp := r.responseToReadIndexReq(rs.req, rs.index); resp.GetTo() != None {
					r.send(resp)
				}
			}
		}
	case pb.MsgUnreachable:
		if pr := r.trk.Progress[m.GetFrom()]; pr != nil && pr.State == tracker.StateReplicate {
			pr.BecomeProbe()
		}
	case pb.MsgSnapStatus:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			return nil
		}
		if pr.State == tracker.StateSnapshot {
			pr.BecomeProbe()
			if m.GetReject() {
				pr.MsgAppFlowPaused = true
			}
			r.sendAppend(m.GetFrom())
		}
	case pb.MsgTransferLeader:
		r.handleLeaderTransfer(m)
	case pb.MsgReadIndex:
		if r.trk.IsSingleton() {
			if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp.GetTo() != None {
				r.send(resp)
			}
			return nil
		}
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, m)
			return nil
		}
		sendMsgReadIndexResponse(r, m)
	case pb.MsgForgetLeader:
	case pb.MsgApp, pb.MsgHeartbeat, pb.MsgSnap:
		if m.GetTerm() == r.Term {
			r.becomeFollower(r.Term, m.GetFrom())
			return r.step(r, m)
		}
	}
	return nil
}

func stepCandidate(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		return ErrProposalDropped
	case pb.MsgApp:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleAppendEntries(m)
	case pb.MsgHeartbeat:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleHeartbeat(m)
	case pb.MsgSnap:
		r.becomeFollower(m.GetTerm(), m.GetFrom())
		r.handleSnapshot(m)
	case pb.MsgVoteResp, pb.MsgPreVoteResp:
		if r.state == StatePreCandidate && m.GetType() != pb.MsgPreVoteResp {
			return nil
		}
		if r.state == StateCandidate && m.GetType() != pb.MsgVoteResp {
			return nil
		}
		_, _, result := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		switch result {
		case quorum.VoteWon:
			if r.state == StatePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
			}
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgTimeoutNow:
		r.hup(campaignTransfer)
	}
	return nil
}

func stepFollower(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if r.lead == None || r.disableProposalForwarding {
			return ErrProposalDropped
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgApp:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.handleAppendEntries(m)
	case pb.MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.handleHeartbeat(m)
	case pb.MsgSnap:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.handleSnapshot(m)
	case pb.MsgTransferLeader:
		if r.lead != None {
			m.To = new(r.lead)
			r.send(m)
		}
	case pb.MsgTimeoutNow:
		r.hup(campaignTransfer)
	case pb.MsgReadIndex:
		if r.lead == None {
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgReadIndexResp:
		if len(m.GetEntries()) == 1 {
			r.readStates = append(r.readStates, ReadState{
				Index:      m.GetIndex(),
				RequestCtx: m.GetEntries()[0].GetData(),
			})
		}
	case pb.MsgForgetLeader:
		if r.readOnly.option != ReadOnlyLeaseBased {
			r.lead = None
		}
	}
	return nil
}

func logSliceFromMsgApp(m *pb.Message) logSlice {
	return logSlice{
		prev:    entryID{term: m.GetLogTerm(), index: m.GetIndex()},
		entries: m.GetEntries(),
	}
}

func (r *raft) handleAppendEntries(m *pb.Message) {
	if m.GetIndex() < r.raftLog.committed {
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(r.raftLog.committed),
		})
		return
	}

	oldCommit := r.raftLog.committed
	lastnewi, ok := r.raftLog.maybeAppend(logSliceFromMsgApp(m), m.GetCommit())
	if ok {
		if r.raftLog.committed != oldCommit {
			traceCommit(r)
		}
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(lastnewi),
		})
		return
	}

	lastIndex := r.raftLog.lastIndex()
	rejectIndex := m.GetIndex()
	if rejectIndex > lastIndex {
		rejectIndex = lastIndex
	}
	hint, term := r.raftLog.findConflictByTerm(rejectIndex, m.GetLogTerm())
	reject := true
	r.send(&pb.Message{
		Type:       pb.MsgAppResp.Enum(),
		To:         new(m.GetFrom()),
		Index:      new(m.GetIndex()),
		Reject:     new(reject),
		RejectHint: new(hint),
		LogTerm:    new(term),
	})
}

func (r *raft) handleHeartbeat(m *pb.Message) {
	oldCommit := r.raftLog.committed
	commit := m.GetCommit()
	if last := r.raftLog.lastIndex(); commit > last {
		commit = last
	}
	r.raftLog.commitTo(commit)
	if r.raftLog.committed != oldCommit {
		traceCommit(r)
	}
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeatResp.Enum(),
		To:      new(m.GetFrom()),
		Context: m.GetContext(),
	})
}

func (r *raft) handleSnapshot(m *pb.Message) {
	snap := pb.EnsureSnapshot(m.GetSnapshot())
	index := snap.GetMetadata().GetIndex()
	if r.restore(snap) {
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(index),
		})
		return
	}
	r.send(&pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		To:    new(m.GetFrom()),
		Index: new(r.raftLog.committed),
	})
}

func (r *raft) restore(s *pb.Snapshot) bool {
	s = pb.EnsureSnapshot(s)
	meta := s.GetMetadata()
	if meta.GetIndex() <= r.raftLog.committed {
		return false
	}
	if r.raftLog.matchTerm(entryID{term: meta.GetTerm(), index: meta.GetIndex()}) {
		oldCommit := r.raftLog.committed
		r.raftLog.commitTo(meta.GetIndex())
		if r.raftLog.committed != oldCommit {
			traceCommit(r)
		}
		return false
	}

	cs := pb.EnsureConfState(meta.GetConfState())
	changer := confchange.Changer{Tracker: r.trk, LastIndex: meta.GetIndex()}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		r.logger.Panicf("failed to restore configuration from snapshot: %v", err)
	}
	if _, ok := prs[r.id]; !ok {
		return false
	}

	r.raftLog.restore(s)
	r.switchToConfig(cfg, prs)
	traceCommit(r)
	return true
}

func (r *raft) promotable() bool {
	pr := r.trk.Progress[r.id]
	return pr != nil && !pr.IsLearner && !r.raftLog.hasNextOrInProgressSnapshot()
}

func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState {
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	var (
		cfg tracker.Config
		prs tracker.ProgressMap
		err error
	)
	if cc == nil || cc.LeaveJoint() {
		cfg, prs, err = changer.LeaveJoint()
	} else if autoLeave, ok := cc.EnterJoint(); ok {
		cfg, prs, err = changer.EnterJoint(autoLeave, cc.Changes...)
	} else {
		cfg, prs, err = changer.Simple(cc.Changes...)
	}
	if err != nil {
		r.logger.Panicf("failed to apply configuration change: %v", err)
	}
	if cc != nil {
		traceChangeConfEvent(cc, r)
	}
	return r.switchToConfig(cfg, prs)
}

func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	r.trk.Config = cfg
	r.trk.Progress = trk
	if !cfg.AutoLeave {
		r.pendingConfIndex = 0
	}

	if pr := r.trk.Progress[r.id]; pr != nil {
		r.isLearner = pr.IsLearner
	} else {
		r.isLearner = false
	}

	traceConfChangeEvent(cfg, r)
	cs := r.trk.ConfState()

	if r.state != StateLeader {
		return cs
	}

	self, ok := r.trk.Progress[r.id]
	if (!ok || self.IsLearner) && r.stepDownOnRemoval {
		r.becomeFollower(r.Term, None)
		return cs
	}

	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id {
			return
		}
		pr.BecomeProbe()
		r.sendAppend(id)
	})
	if r.maybeCommit() {
		r.bcastAppend()
	}
	if r.leadTransferee != None {
		pr := r.trk.Progress[r.leadTransferee]
		if pr == nil || pr.IsLearner {
			r.abortLeaderTransfer()
		}
	}
	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state.GetCommit() < r.raftLog.committed {
		r.logger.Panicf("hard state commit %d moves commit backwards from %d", state.GetCommit(), r.raftLog.committed)
	}
	r.Term = state.GetTerm()
	r.Vote = state.GetVote()
	r.raftLog.commitTo(state.GetCommit())
}

func (r *raft) pastElectionTimeout() bool {
	return r.electionElapsed >= r.randomizedElectionTimeout
}

func (r *raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + globalRand.Intn(r.electionTimeout)
}

func (r *raft) sendTimeoutNow(to uint64) {
	r.send(&pb.Message{Type: pb.MsgTimeoutNow.Enum(), To: new(to)})
}

func (r *raft) abortLeaderTransfer() {
	r.leadTransferee = None
}

func (r *raft) committedEntryInCurrentTerm() bool {
	if r.raftLog.committed == 0 {
		return false
	}
	t, err := r.raftLog.term(r.raftLog.committed)
	return r.raftLog.zeroTermOnOutOfBounds(t, err) == r.Term
}

func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message {
	if len(req.GetEntries()) == 0 {
		return &pb.Message{}
	}
	if req.GetFrom() == None || req.GetFrom() == r.id {
		r.readStates = append(r.readStates, ReadState{
			Index:      readIndex,
			RequestCtx: req.GetEntries()[0].GetData(),
		})
		return &pb.Message{}
	}
	return &pb.Message{
		Type:    pb.MsgReadIndexResp.Enum(),
		To:      new(req.GetFrom()),
		Index:   new(readIndex),
		Entries: req.GetEntries(),
	}
}

func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	s := payloadsSize(ents)
	if r.maxUncommittedSize == noLimit || s == 0 || r.uncommittedSize+s <= r.maxUncommittedSize {
		r.uncommittedSize += s
		return true
	}
	return false
}

func (r *raft) reduceUncommittedSize(s entryPayloadSize) {
	if s > r.uncommittedSize {
		r.uncommittedSize = 0
		return
	}
	r.uncommittedSize -= s
}

func releasePendingReadIndexMessages(r *raft) {
	if len(r.pendingReadIndexMessages) == 0 {
		return
	}
	if !r.committedEntryInCurrentTerm() {
		return
	}
	pending := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil
	for _, m := range pending {
		sendMsgReadIndexResponse(r, m)
	}
}

func sendMsgReadIndexResponse(r *raft, m *pb.Message) {
	switch r.readOnly.option {
	case ReadOnlySafe:
		r.readOnly.addRequest(r.raftLog.committed, m)
		r.readOnly.recvAck(r.id, r.readOnly.heartbeatCtx())
		r.bcastHeartbeat()
	case ReadOnlyLeaseBased:
		if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp.GetTo() != None {
			r.send(resp)
		}
	}
}

func (r *raft) sortedPeerIDs() []uint64 {
	ids := make([]uint64, 0, len(r.trk.Progress))
	for id := range r.trk.Progress {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (r *raft) handleVoteRequest(m *pb.Message) error {
	force := bytes.Equal(m.GetContext(), []byte(campaignTransfer))
	inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout && !force
	canVote := m.GetType() == pb.MsgPreVote || r.Vote == None || r.Vote == m.GetFrom()
	upToDate := r.raftLog.isUpToDate(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
	grant := !inLease && canVote && upToDate

	if grant && m.GetType() == pb.MsgVote {
		r.electionElapsed = 0
		r.Vote = m.GetFrom()
	}

	respType := voteRespMsgType(m.GetType())
	reject := !grant
	r.send(&pb.Message{
		Type:   respType.Enum(),
		To:     new(m.GetFrom()),
		Term:   new(m.GetTerm()),
		Reject: new(reject),
	})
	return nil
}

func (r *raft) decodeConfChange(e *pb.Entry) (*pb.ConfChangeV2, error) {
	switch e.GetType() {
	case pb.EntryConfChange:
		var cc pb.ConfChange
		if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
			return nil, err
		}
		return cc.AsV2(), nil
	case pb.EntryConfChangeV2:
		var cc pb.ConfChangeV2
		if err := proto.Unmarshal(e.GetData(), &cc); err != nil {
			return nil, err
		}
		return cc.AsV2(), nil
	default:
		return nil, nil
	}
}

func (r *raft) validateConfChange(cc *pb.ConfChangeV2) error {
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	if cc == nil || cc.LeaveJoint() {
		_, _, err := changer.LeaveJoint()
		return err
	}
	if autoLeave, ok := cc.EnterJoint(); ok {
		_, _, err := changer.EnterJoint(autoLeave, cc.Changes...)
		return err
	}
	_, _, err := changer.Simple(cc.Changes...)
	return err
}

func (r *raft) handleLeaderTransfer(m *pb.Message) {
	transferee := m.GetFrom()
	if transferee == None {
		transferee = m.GetTo()
	}
	if transferee == None || transferee == r.id {
		return
	}
	pr := r.trk.Progress[transferee]
	if pr == nil || pr.IsLearner {
		return
	}
	if r.leadTransferee != None {
		if r.leadTransferee == transferee {
			return
		}
		r.abortLeaderTransfer()
	}
	r.leadTransferee = transferee
	r.electionElapsed = 0
	if pr.Match == r.raftLog.lastIndex() {
		r.sendTimeoutNow(transferee)
	} else {
		r.sendAppend(transferee)
	}
}
