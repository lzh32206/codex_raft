// 2
package raft

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sync"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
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

var globalRand = &lockedRand{}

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
	names := [...]string{
		StateFollower:     "StateFollower",
		StateCandidate:    "StateCandidate",
		StateLeader:       "StateLeader",
		StatePreCandidate: "StatePreCandidate",
	}
	if st < numStates {
		return names[st]
	}
	return fmt.Sprintf("StateType(%d)", st)
}

type ReadOnlyOption int

const (
	ReadOnlySafe ReadOnlyOption = iota
	ReadOnlyLeaseBased
)

type Config struct {
	ID                          uint64
	ElectionTick                int
	HeartbeatTick               int
	Storage                     Storage
	Applied                     uint64
	AsyncStorageWrites          bool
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
		return errors.New("raft: ID must be non-zero")
	}
	if IsLocalMsgTarget(c.ID) {
		return fmt.Errorf("raft: ID %d is reserved for local messages", c.ID)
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
		c.MaxSizePerMsg = noLimit
	}
	if c.MaxInflightBytes != 0 && c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("raft: MaxInflightBytes must be at least MaxSizePerMsg")
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("raft: ReadOnlyLeaseBased requires CheckQuorum")
	}
	if c.Logger == nil {
		c.Logger = getLogger()
	}
	if c.MaxUncommittedEntriesSize == 0 {
		c.MaxUncommittedEntriesSize = noLimit
	}
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = c.MaxSizePerMsg
	}
	if c.MaxInflightBytes == 0 {
		c.MaxInflightBytes = noLimit
	}
	return nil
}

type raft struct {
	id                          uint64
	Term                        uint64
	Vote                        uint64
	readStates                  []ReadState
	raftLog                     *raftLog
	maxMsgSize                  entryEncodingSize
	maxUncommittedSize          entryPayloadSize
	trk                         tracker.ProgressTracker
	state                       StateType
	isLearner                   bool
	msgs                        []*pb.Message
	msgsAfterAppend             []*pb.Message
	lead                        uint64
	leadTransferee              uint64
	pendingConfIndex            uint64
	disableConfChangeValidation bool
	uncommittedSize             entryPayloadSize
	readOnly                    *readOnly
	electionElapsed             int
	heartbeatElapsed            int
	checkQuorum                 bool
	preVote                     bool
	heartbeatTimeout            int
	electionTimeout             int
	randomizedElectionTimeout   int
	disableProposalForwarding   bool
	stepDownOnRemoval           bool
	tick                        func()
	step                        stepFunc
	logger                      Logger
	pendingReadIndexMessages    []*pb.Message
	traceLogger                 TraceLogger
}

type stepFunc func(r *raft, m *pb.Message) error

func newRaft(c *Config) *raft {
	if err := c.validate(); err != nil {
		panic(err)
	}

	raftLog := newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady))
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		c.Logger.Panicf("raft: cannot load initial state: %v", err)
	}

	r := &raft{
		id:                          c.ID,
		raftLog:                     raftLog,
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		trk:                         tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes),
		lead:                        None,
		leadTransferee:              None,
		disableConfChangeValidation: c.DisableConfChangeValidation,
		readOnly:                    newReadOnly(c.ReadOnlyOption),
		checkQuorum:                 c.CheckQuorum,
		preVote:                     c.PreVote,
		heartbeatTimeout:            c.HeartbeatTick,
		electionTimeout:             c.ElectionTick,
		disableProposalForwarding:   c.DisableProposalForwarding,
		stepDownOnRemoval:           c.StepDownOnRemoval,
		logger:                      c.Logger,
		traceLogger:                 c.TraceLogger,
	}
	r.resetRandomizedElectionTimeout()

	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		r.logger.Panicf("raft: cannot restore configuration: %v", err)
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
	case pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
		if m.GetTerm() == 0 {
			r.logger.Panicf("raft: vote message %v from %d to %d has zero term", m.GetType(), m.GetFrom(), m.GetTo())
		}
	case pb.MsgProp, pb.MsgReadIndex:
	default:
		m.Term = new(r.Term)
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
	if pr == nil || pr.IsPaused() {
		return false
	}

	next := pr.Next
	prev := next - 1
	prevTerm, err := r.raftLog.term(prev)
	if err != nil {
		if errors.Is(err, ErrCompacted) {
			return r.maybeSendSnapshot(to, pr)
		}
		r.logger.Panicf("raft: term(%d) unavailable while sending append to %d: %v", prev, to, err)
		return false
	}

	ents, err := r.raftLog.entries(next, r.maxMsgSize)
	if err != nil {
		if errors.Is(err, ErrCompacted) {
			return r.maybeSendSnapshot(to, pr)
		}
		r.logger.Panicf("raft: entries from %d unavailable while sending append to %d: %v", next, to, err)
		return false
	}

	if len(ents) == 0 && !sendIfEmpty && !pr.CanBumpCommit(r.raftLog.committed) {
		return false
	}

	commit := r.raftLog.committed
	r.send(&pb.Message{
		Type:    pb.MsgApp.Enum(),
		To:      new(to),
		Index:   new(prev),
		LogTerm: new(prevTerm),
		Entries: ents,
		Commit:  new(commit),
	})
	pr.SentEntries(len(ents), uint64(payloadsSize(ents)))
	pr.SentCommit(commit)
	return true
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	snap, err := r.raftLog.snapshot()
	if err != nil {
		if errors.Is(err, ErrSnapshotTemporarilyUnavailable) {
			return false
		}
		r.logger.Panicf("raft: snapshot unavailable for %d: %v", to, err)
		return false
	}
	if IsEmptySnap(snap) {
		return false
	}
	snap = pb.EnsureSnapshot(snap)
	meta := snap.GetMetadata()
	index := meta.GetIndex()
	if index <= pr.Match {
		return false
	}
	pr.BecomeSnapshot(index)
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
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		if id != r.id {
			r.sendAppend(id)
		}
	})
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		if id != r.id {
			r.sendHeartbeat(id, ctx)
		}
	})
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	if index > oldApplied {
		pageSize := r.raftLog.maxApplyingEntsSize
		if pageSize == 0 {
			pageSize = entryEncodingSize(noLimit)
		}
		_ = r.raftLog.scan(oldApplied+1, index+1, pageSize, func(ents []*pb.Entry) error {
			r.reduceUncommittedSize(payloadsSize(ents))
			return nil
		})
	}
	r.raftLog.appliedTo(index, size)
	if r.trk.Config.AutoLeave && oldApplied < r.pendingConfIndex && r.pendingConfIndex <= index {
		m, err := confChangeToMsg(nil)
		if err != nil {
			r.logger.Panicf("raft: cannot create auto-leave conf change: %v", err)
		}
		if err := r.Step(m); err != nil {
			r.logger.Panicf("raft: cannot propose auto-leave conf change: %v", err)
		}
	}
}

func (r *raft) appliedSnap(snap *pb.Snapshot) {
	if IsEmptySnap(snap) {
		return
	}
	snap = pb.EnsureSnapshot(snap)
	index := snap.GetMetadata().GetIndex()
	r.raftLog.stableSnapTo(index)
	r.raftLog.appliedTo(index, 0)
}

func (r *raft) maybeCommit() bool {
	index := r.trk.Committed()
	if r.raftLog.maybeCommit(entryID{term: r.Term, index: index}) {
		traceCommit(r)
		releasePendingReadIndexMessages(r)
		return true
	}
	return false
}

func (r *raft) reset(term uint64) {
	if term != r.Term {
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
	last := r.raftLog.lastIndex()
	ents := make([]*pb.Entry, len(es))
	for i, e := range es {
		ne := proto.Clone(e).(*pb.Entry)
		index := last + uint64(i) + 1
		ne.Term = new(r.Term)
		ne.Index = new(index)
		if ne.Type == nil {
			ne.Type = pb.EntryNormal.Enum()
		}
		ents[i] = ne
	}
	last = r.raftLog.append(ents...)
	traceReplicate(r, ents...)
	r.send(&pb.Message{
		Type:   pb.MsgAppResp.Enum(),
		To:     new(r.id),
		Index:  new(last),
		Reject: new(false),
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
			if err := r.Step(&pb.Message{Type: pb.MsgCheckQuorum.Enum(), From: new(r.id), To: new(r.id)}); err != nil {
				r.logger.Panicf("raft: check quorum failed: %v", err)
			}
		}
		if r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}

	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		if err := r.Step(&pb.Message{Type: pb.MsgBeat.Enum(), From: new(r.id), To: new(r.id)}); err != nil {
			r.logger.Panicf("raft: heartbeat tick failed: %v", err)
		}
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
	r.step = stepLeader
	r.tick = r.tickHeartbeat
	r.reset(r.Term)
	r.state = StateLeader
	r.lead = r.id
	if pr := r.trk.Progress[r.id]; pr != nil {
		pr.Match = r.raftLog.lastIndex()
		pr.Next = pr.Match + 1
		pr.RecentActive = true
	}
	if !r.appendEntry(&pb.Entry{Type: pb.EntryNormal.Enum()}) {
		r.logger.Panicf("raft: leader could not append the initial entry")
	}
	traceBecomeLeader(r)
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
	lo := r.raftLog.applied + 1
	hi := r.raftLog.committed + 1
	if hi <= lo {
		return false
	}
	found := false
	pageSize := r.raftLog.maxApplyingEntsSize
	if pageSize == 0 {
		pageSize = entryEncodingSize(noLimit)
	}
	err := r.raftLog.scan(lo, hi, pageSize, func(ents []*pb.Entry) error {
		for _, e := range ents {
			switch e.GetType() {
			case pb.EntryConfChange, pb.EntryConfChangeV2:
				found = true
				return errors.New("found unapplied conf change")
			}
		}
		return nil
	})
	return found || err != nil
}

func (r *raft) campaign(t CampaignType) {
	var msgType pb.MessageType
	var term uint64
	var ctx []byte

	if t == campaignPreElection {
		r.becomePreCandidate()
		msgType = pb.MsgPreVote
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		msgType = pb.MsgVote
		term = r.Term
		if t == campaignTransfer {
			ctx = []byte(campaignTransfer)
		}
	}

	r.send(&pb.Message{
		Type:   voteRespMsgType(msgType).Enum(),
		To:     new(r.id),
		From:   new(r.id),
		Term:   new(term),
		Reject: new(false),
	})

	last := r.raftLog.lastEntryID()
	for _, id := range r.voterIDs() {
		if id == r.id {
			continue
		}
		r.send(&pb.Message{
			Type:    msgType.Enum(),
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
		if r.state != StateLeader {
			if r.preVote {
				r.hup(campaignPreElection)
			} else {
				r.hup(campaignElection)
			}
		}
		return nil
	case pb.MsgBeat:
		if r.state == StateLeader {
			r.bcastHeartbeat()
		}
		return nil
	case pb.MsgStorageAppendResp:
		r.handleStorageAppendResp(m)
		return nil
	case pb.MsgStorageApplyResp:
		r.handleStorageApplyResp(m)
		return nil
	}

	if m.GetTerm() > r.Term {
		switch m.GetType() {
		case pb.MsgPreVote:
		case pb.MsgPreVoteResp:
			if m.GetReject() {
				r.becomeFollower(m.GetTerm(), None)
			}
		default:
			lead := None
			if isLeaderMessage(m.GetType()) {
				lead = m.GetFrom()
			}
			r.becomeFollower(m.GetTerm(), lead)
		}
	} else if m.GetTerm() < r.Term && m.GetTerm() != 0 {
		switch m.GetType() {
		case pb.MsgVote, pb.MsgPreVote:
			term := r.Term
			r.send(&pb.Message{
				Type:   voteRespMsgType(m.GetType()).Enum(),
				To:     new(m.GetFrom()),
				Term:   new(term),
				Reject: new(true),
			})
		case pb.MsgApp, pb.MsgSnap:
			reject := true
			hint := r.raftLog.lastIndex()
			r.send(&pb.Message{
				Type:       pb.MsgAppResp.Enum(),
				To:         new(m.GetFrom()),
				Index:      new(r.raftLog.committed),
				Reject:     new(reject),
				RejectHint: new(hint),
			})
		case pb.MsgHeartbeat:
			r.send(&pb.Message{
				Type:    pb.MsgHeartbeatResp.Enum(),
				To:      new(m.GetFrom()),
				Context: m.Context,
			})
		}
		return nil
	}

	switch m.GetType() {
	case pb.MsgVote, pb.MsgPreVote:
		r.handleVoteRequest(m)
		return nil
	case pb.MsgApp, pb.MsgHeartbeat, pb.MsgSnap:
		if m.GetTerm() == r.Term && r.state != StateFollower {
			r.becomeFollower(r.Term, m.GetFrom())
		}
	}

	return r.step(r, m)
}

func stepLeader(r *raft, m *pb.Message) error {
	pr := r.trk.Progress[m.GetFrom()]

	switch m.GetType() {
	case pb.MsgCheckQuorum:
		if !r.trk.QuorumActive() {
			r.becomeFollower(r.Term, None)
			return nil
		}
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			pr.RecentActive = id == r.id
		})
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			return nil
		}
		if r.trk.Progress[r.id] == nil {
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			return ErrProposalDropped
		}
		ents := m.GetEntries()
		pendingConfIndex, err := r.prepareProposalEntries(ents)
		if err != nil {
			return ErrProposalDropped
		}
		if !r.appendEntry(ents...) {
			return ErrProposalDropped
		}
		if pendingConfIndex != 0 {
			r.pendingConfIndex = pendingConfIndex
		}
		r.bcastAppend()
	case pb.MsgAppResp:
		if pr == nil {
			return nil
		}
		pr.RecentActive = true
		if m.GetReject() {
			if pr.MaybeDecrTo(m.GetIndex(), m.GetRejectHint()) {
				pr.BecomeProbe()
				r.sendAppend(m.GetFrom())
			}
			return nil
		}
		if pr.State == tracker.StateReplicate && pr.Inflights != nil {
			pr.Inflights.FreeLE(m.GetIndex())
		}
		if pr.MaybeUpdate(m.GetIndex()) {
			switch pr.State {
			case tracker.StateProbe:
				pr.BecomeReplicate()
			case tracker.StateSnapshot:
				if pr.Match >= pr.PendingSnapshot {
					pr.BecomeProbe()
				}
			}
			if r.maybeCommit() {
				r.bcastAppend()
			} else {
				r.sendAppend(m.GetFrom())
			}
		} else {
			r.sendAppend(m.GetFrom())
		}
		if r.leadTransferee == m.GetFrom() && pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(m.GetFrom())
		}
	case pb.MsgHeartbeatResp:
		if pr == nil {
			return nil
		}
		pr.RecentActive = true
		if pr.Match < r.raftLog.lastIndex() {
			r.sendAppend(m.GetFrom())
		}
		r.readOnly.recvAck(m.GetFrom(), m.Context)
		for _, rs := range r.readOnly.maybeAdvance(r.trk.Voters) {
			resp := r.responseToReadIndexReq(rs.req, rs.index)
			if resp != nil {
				r.send(resp)
			}
		}
	case pb.MsgSnapStatus:
		if pr == nil {
			return nil
		}
		pr.BecomeProbe()
		r.sendAppend(m.GetFrom())
	case pb.MsgUnreachable:
		if pr != nil && pr.State == tracker.StateReplicate {
			pr.BecomeProbe()
		}
	case pb.MsgReadIndex:
		sendMsgReadIndexResponse(r, m)
	case pb.MsgTransferLeader:
		leadTransferee := m.GetFrom()
		if leadTransferee == None {
			return nil
		}
		pr := r.trk.Progress[leadTransferee]
		if pr == nil || pr.IsLearner || leadTransferee == r.id {
			return nil
		}
		if r.leadTransferee != None {
			if r.leadTransferee == leadTransferee {
				return nil
			}
			r.abortLeaderTransfer()
		}
		r.leadTransferee = leadTransferee
		r.electionElapsed = 0
		if pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(leadTransferee)
		} else {
			r.sendAppend(leadTransferee)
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
	case pb.MsgReadIndex:
		if r.lead == None {
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgTransferLeader:
		if r.lead == None {
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgTimeoutNow:
		r.hup(campaignTransfer)
	case pb.MsgForgetLeader:
		r.lead = None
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
	lastnewi, ok := r.raftLog.maybeAppend(logSliceFromMsgApp(m), m.GetCommit())
	if ok {
		r.send(&pb.Message{
			Type:   pb.MsgAppResp.Enum(),
			To:     new(m.GetFrom()),
			Index:  new(lastnewi),
			Reject: new(false),
		})
		return
	}

	hintIndex, hintTerm := r.raftLog.findConflictByTerm(m.GetIndex(), m.GetLogTerm())
	reject := true
	r.send(&pb.Message{
		Type:       pb.MsgAppResp.Enum(),
		To:         new(m.GetFrom()),
		Index:      new(m.GetIndex()),
		LogTerm:    new(hintTerm),
		Reject:     new(reject),
		RejectHint: new(hintIndex),
	})
}

func (r *raft) handleHeartbeat(m *pb.Message) {
	commit := m.GetCommit()
	if commit > r.raftLog.lastIndex() {
		commit = r.raftLog.lastIndex()
	}
	r.raftLog.commitTo(commit)
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeatResp.Enum(),
		To:      new(m.GetFrom()),
		Context: m.Context,
	})
}

func (r *raft) handleSnapshot(m *pb.Message) {
	snap := m.GetSnapshot()
	if r.restore(snap) {
		snap = pb.EnsureSnapshot(snap)
		index := snap.GetMetadata().GetIndex()
		r.send(&pb.Message{
			Type:   pb.MsgAppResp.Enum(),
			To:     new(m.GetFrom()),
			Index:  new(index),
			Reject: new(false),
		})
		return
	}
	reject := true
	r.send(&pb.Message{
		Type:   pb.MsgAppResp.Enum(),
		To:     new(m.GetFrom()),
		Index:  new(r.raftLog.committed),
		Reject: new(reject),
	})
}

func (r *raft) restore(s *pb.Snapshot) bool {
	if IsEmptySnap(s) {
		return false
	}
	s = pb.EnsureSnapshot(s)
	meta := s.GetMetadata()
	index := meta.GetIndex()
	term := meta.GetTerm()
	if index <= r.raftLog.committed {
		return false
	}
	if r.raftLog.matchTerm(entryID{term: term, index: index}) {
		r.raftLog.commitTo(index)
		return false
	}

	changer := confchange.Changer{Tracker: r.trk, LastIndex: index}
	cfg, prs, err := confchange.Restore(changer, meta.GetConfState())
	if err != nil {
		r.logger.Panicf("raft: cannot restore snapshot config: %v", err)
	}
	if prs[r.id] == nil {
		return false
	}
	r.raftLog.restore(s)
	r.switchToConfig(cfg, prs)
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
		r.logger.Panicf("raft: cannot apply conf change %s: %v", DescribeConfChange(cc), err)
	}
	if cc != nil {
		traceChangeConfEvent(cc, r)
	}
	r.pendingConfIndex = 0
	return r.switchToConfig(cfg, prs)
}

func (r *raft) switchToConfig(cfg tracker.Config, prs tracker.ProgressMap) *pb.ConfState {
	r.trk.Config = cfg
	r.trk.Progress = prs
	r.isLearner = false
	if pr := r.trk.Progress[r.id]; pr != nil {
		r.isLearner = pr.IsLearner
	}

	cs := r.trk.ConfState()
	traceConfChangeEvent(cfg, r)

	if r.state != StateLeader {
		return cs
	}

	self := r.trk.Progress[r.id]
	if self == nil || self.IsLearner {
		if r.stepDownOnRemoval {
			r.becomeFollower(r.Term, None)
		}
		return cs
	}

	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if id == r.id {
			pr.Match = r.raftLog.lastIndex()
			pr.Next = pr.Match + 1
			pr.RecentActive = true
			return
		}
		if pr.Match == 0 && pr.Next == 0 {
			pr.Next = r.raftLog.lastIndex() + 1
		}
	})
	if r.maybeCommit() {
		r.bcastAppend()
	}
	if r.leadTransferee != None {
		if pr := r.trk.Progress[r.leadTransferee]; pr == nil || pr.IsLearner {
			r.abortLeaderTransfer()
		}
	}
	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state.GetCommit() < r.raftLog.committed {
		r.logger.Panicf("raft: hard state commit %d is behind committed %d", state.GetCommit(), r.raftLog.committed)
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
	r.send(&pb.Message{
		Type: pb.MsgTimeoutNow.Enum(),
		To:   new(to),
	})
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
	ctx := readIndexCtx(req)
	if req.GetFrom() == None || req.GetFrom() == r.id {
		r.readStates = append(r.readStates, ReadState{Index: readIndex, RequestCtx: ctx})
		return nil
	}
	return &pb.Message{
		Type:    pb.MsgReadIndexResp.Enum(),
		To:      new(req.GetFrom()),
		Index:   new(readIndex),
		Entries: req.GetEntries(),
		Context: ctx,
	}
}

func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	size := payloadsSize(ents)
	if size == 0 {
		return true
	}
	if r.maxUncommittedSize == entryPayloadSize(noLimit) {
		r.uncommittedSize += size
		return true
	}
	if size > r.maxUncommittedSize || r.uncommittedSize > r.maxUncommittedSize-size {
		return false
	}
	r.uncommittedSize += size
	return true
}

func (r *raft) reduceUncommittedSize(s entryPayloadSize) {
	if s >= r.uncommittedSize {
		r.uncommittedSize = 0
		return
	}
	r.uncommittedSize -= s
}

func releasePendingReadIndexMessages(r *raft) {
	if !r.committedEntryInCurrentTerm() {
		return
	}
	msgs := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil
	for _, m := range msgs {
		sendMsgReadIndexResponse(r, m)
	}
}

func sendMsgReadIndexResponse(r *raft, m *pb.Message) {
	if !r.committedEntryInCurrentTerm() {
		r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, raftCloneMessage(m))
		return
	}
	if r.trk.IsSingleton() || r.readOnly.option == ReadOnlyLeaseBased {
		if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp != nil {
			r.send(resp)
		}
		return
	}
	r.readOnly.addRequest(r.raftLog.committed, m)
	r.bcastHeartbeatWithCtx(readIndexCtx(m))
}

func (r *raft) handleVoteRequest(m *pb.Message) {
	force := bytes.Equal(m.Context, []byte(campaignTransfer))
	inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
	canVote := r.Vote == None || r.Vote == m.GetFrom() || (m.GetType() == pb.MsgPreVote && m.GetTerm() > r.Term)
	logOK := r.raftLog.isUpToDate(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
	grant := canVote && logOK && (force || !inLease)

	respTerm := r.Term
	if m.GetType() == pb.MsgPreVote {
		respTerm = m.GetTerm()
	}
	if grant && m.GetType() == pb.MsgVote {
		r.Vote = m.GetFrom()
		r.electionElapsed = 0
	}
	reject := !grant
	r.send(&pb.Message{
		Type:   voteRespMsgType(m.GetType()).Enum(),
		To:     new(m.GetFrom()),
		Term:   new(respTerm),
		Reject: new(reject),
	})
}

func (r *raft) handleStorageAppendResp(m *pb.Message) {
	for _, e := range m.GetEntries() {
		r.raftLog.stableTo(entryID{term: e.GetTerm(), index: e.GetIndex()})
	}
	if m.GetIndex() != 0 {
		r.raftLog.stableTo(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
	}
	if !IsEmptySnap(m.GetSnapshot()) {
		snap := pb.EnsureSnapshot(m.GetSnapshot())
		r.raftLog.stableSnapTo(snap.GetMetadata().GetIndex())
	}
	if len(r.msgsAfterAppend) > 0 {
		r.msgs = append(r.msgs, r.msgsAfterAppend...)
		r.msgsAfterAppend = nil
	}
}

func (r *raft) handleStorageApplyResp(m *pb.Message) {
	size := entsSize(m.GetEntries())
	index := m.GetIndex()
	if index == 0 {
		ents := m.GetEntries()
		if len(ents) > 0 {
			index = ents[len(ents)-1].GetIndex()
		}
	}
	if index != 0 {
		r.appliedTo(index, size)
	}
	if !IsEmptySnap(m.GetSnapshot()) {
		r.appliedSnap(m.GetSnapshot())
	}
}

func (r *raft) prepareProposalEntries(ents []*pb.Entry) (uint64, error) {
	var pending uint64
	last := r.raftLog.lastIndex()
	for i, e := range ents {
		switch e.GetType() {
		case pb.EntryConfChange:
			if pending != 0 {
				return 0, errors.New("multiple configuration changes in one proposal")
			}
			if r.disableConfChangeValidation {
				pending = last + uint64(i) + 1
				continue
			}
			var cc pb.ConfChange
			if err := proto.Unmarshal(e.Data, &cc); err != nil {
				return 0, err
			}
			if err := r.validateConfChange(cc.AsV2()); err != nil {
				return 0, err
			}
			pending = last + uint64(i) + 1
		case pb.EntryConfChangeV2:
			if pending != 0 {
				return 0, errors.New("multiple configuration changes in one proposal")
			}
			if r.disableConfChangeValidation {
				pending = last + uint64(i) + 1
				continue
			}
			var cc pb.ConfChangeV2
			if err := proto.Unmarshal(e.Data, &cc); err != nil {
				return 0, err
			}
			if err := r.validateConfChange(&cc); err != nil {
				return 0, err
			}
			pending = last + uint64(i) + 1
		}
	}
	return pending, nil
}

func (r *raft) validateConfChange(cc *pb.ConfChangeV2) error {
	if r.pendingConfIndex != 0 {
		return fmt.Errorf("pending conf change at index %d", r.pendingConfIndex)
	}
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

func (r *raft) voterIDs() []uint64 {
	ids := make([]uint64, 0, len(r.trk.Progress))
	for id, pr := range r.trk.Progress {
		if pr != nil && !pr.IsLearner {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func readIndexCtx(m *pb.Message) []byte {
	if ents := m.GetEntries(); len(ents) > 0 {
		return ents[0].Data
	}
	return m.Context
}

func raftCloneMessage(m *pb.Message) *pb.Message {
	return proto.Clone(m).(*pb.Message)
}

func isLeaderMessage(t pb.MessageType) bool {
	return t == pb.MsgApp || t == pb.MsgHeartbeat || t == pb.MsgSnap
}
