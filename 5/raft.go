// 5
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

var errBreak = errors.New("break")

type lockedRand struct {
	mu sync.Mutex
}

func (r *lockedRand) Intn(n int) int {
	r.mu.Lock()
	v, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	r.mu.Unlock()
	if err != nil {
		panic(err)
	}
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

var stmap = [...]string{
	"StateFollower", "StateCandidate", "StateLeader", "StatePreCandidate",
}

func (st StateType) String() string {
	return stmap[st]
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
	if c.MaxInflightBytes != 0 && c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("raft: MaxInflightBytes must be zero or at least MaxSizePerMsg")
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("raft: ReadOnlyLeaseBased requires CheckQuorum")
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
	if c.Logger == nil {
		c.Logger = getLogger()
	}
	return nil
}

func newRaft(c *Config) *raft {
	if err := c.validate(); err != nil {
		panic(err)
	}
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}
	cs = pb.EnsureConfState(cs)
	r := &raft{
		id:                          c.ID,
		raftLog:                     newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady)),
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		trk:                         tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes),
		state:                       StateFollower,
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
	traceInitState(r)
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		panic(err)
	}
	restored := r.switchToConfig(cfg, prs)
	assertConfStatesEquivalent(r.logger, cs, restored)
	if hs != nil && !IsEmptyHardState(hs) {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		r.raftLog.appliedTo(c.Applied, 0)
	}
	r.becomeFollower(r.Term, None)
	nodes := r.trk.VoterNodes()
	slices.Sort(nodes)
	nodesStrs := make([]string, 0, len(nodes))
	for _, id := range nodes {
		nodesStrs = append(nodesStrs, fmt.Sprintf("%x", id))
	}
	lastID := r.raftLog.lastEntryID()
	r.logger.Infof("newRaft %x [peers: [%s], term: %d, commit: %d, applied: %d, lastindex: %d, lastterm: %d]",
		r.id, strings.Join(nodesStrs, ","), r.Term, r.raftLog.committed, r.raftLog.applied, lastID.index, lastID.term)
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
	if m == nil {
		panic("raft: cannot send nil message")
	}
	m.From = new(r.id)
	msgt := m.GetType()
	switch msgt {
	case pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
		if m.GetTerm() == 0 {
			r.logger.Panicf("term should be set when sending %s", m.GetType())
		}
	case pb.MsgProp, pb.MsgReadIndex:
		if m.GetTerm() != 0 {
			r.logger.Panicf("term should not be set when sending %s (was %d)", m.GetType(), m.GetTerm())
		}
	default:
		if !IsLocalMsg(msgt) {
			if m.GetTerm() != 0 {
				r.logger.Panicf("term should not be set when sending %s (was %d)", m.GetType(), m.GetTerm())
			}
			m.Term = new(r.Term)
		}
	}
	durableResponse := msgt == pb.MsgAppResp || msgt == pb.MsgVoteResp || msgt == pb.MsgPreVoteResp
	if m.GetTo() == r.id && !durableResponse {
		r.logger.Panicf("message should not be self-addressed when sending %s", m.GetType())
	}
	traceSendMessage(r, m)
	if durableResponse {
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
		return
	}
	r.msgs = append(r.msgs, m)
}

func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.trk.Progress[to]
	if pr == nil || pr.IsPaused() {
		return false
	}
	prevIndex := pr.Next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil {
		return r.maybeSendSnapshot(to, pr)
	}
	var ents []*pb.Entry
	if !(pr.State == tracker.StateReplicate && pr.Inflights.Full()) {
		ents, err = r.raftLog.entries(pr.Next, r.maxMsgSize)
		if err != nil {
			return r.maybeSendSnapshot(to, pr)
		}
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	commit := r.raftLog.committed
	lastEntry := prevIndex + uint64(len(ents))
	if commit > lastEntry {
		commit = lastEntry
	}
	m := &pb.Message{
		Type:    pb.MsgApp.Enum(),
		To:      new(to),
		Index:   new(prevIndex),
		LogTerm: new(prevTerm),
		Entries: ents,
		Commit:  new(commit),
	}
	if len(ents) > 0 {
		pr.SentEntries(len(ents), uint64(entsSize(ents)))
	}
	pr.SentCommit(commit)
	r.send(m)
	return true
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if pr == nil || !pr.RecentActive {
		r.logger.Debugf("ignore sending snapshot to %x since it is not recently active", to)
		return false
	}
	snapshot, err := r.raftLog.snapshot()
	if err == ErrSnapshotTemporarilyUnavailable {
		r.logger.Debugf("%x failed to send snapshot to %x because snapshot is temporarily unavailable", r.id, to)
		return false
	}
	if err != nil {
		panic(err)
	}
	snapshot = pb.EnsureSnapshot(snapshot)
	if IsEmptySnap(snapshot) {
		panic("raft: need non-empty snapshot")
	}
	sindex := snapshot.GetMetadata().GetIndex()
	sterm := snapshot.GetMetadata().GetTerm()
	pr.BecomeSnapshot(sindex)
	r.logger.Debugf("%x [firstindex: %d, commit: %d] sent snapshot[index: %d, term: %d] to %x [%s]",
		r.id, r.raftLog.firstIndex(), r.raftLog.committed, sindex, sterm, to, pr)
	r.logger.Debugf("%x paused sending replication messages to %x [%s]", r.id, to, pr)
	r.send(&pb.Message{
		Type:     pb.MsgSnap.Enum(),
		To:       new(to),
		Snapshot: snapshot,
	})
	return true
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	pr := r.trk.Progress[to]
	if pr == nil {
		return
	}
	commit := r.raftLog.committed
	if pr.Match < commit {
		commit = pr.Match
	}
	pr.SentCommit(commit)
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeat.Enum(),
		To:      new(to),
		Commit:  new(commit),
		Context: ctx,
	})
}

func (r *raft) bcastAppend() {
	for _, id := range sortedProgressIDs(r.trk.Progress) {
		if id == r.id {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	for _, id := range sortedProgressIDs(r.trk.Progress) {
		if id == r.id {
			continue
		}
		r.sendHeartbeat(id, ctx)
	}
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	if index < oldApplied {
		index = oldApplied
	}
	r.raftLog.appliedTo(index, size)
	if r.state == StateLeader && r.trk.AutoLeave && oldApplied < r.pendingConfIndex && r.pendingConfIndex <= index {
		m, err := confChangeToMsg(nil)
		if err != nil {
			panic(err)
		}
		if err := r.Step(m); err != nil {
			r.logger.Debugf("not initiating automatic transition out of joint configuration %s: %v", r.trk.Config, err)
		} else {
			r.logger.Infof("initiating automatic transition out of joint configuration %s", r.trk.Config)
		}
	}
}

func (r *raft) appliedSnap(snap *pb.Snapshot) {
	snap = pb.EnsureSnapshot(snap)
	index := snap.GetMetadata().GetIndex()
	r.raftLog.stableSnapTo(index)
	r.appliedTo(index, 0)
}

func (r *raft) maybeCommit() bool {
	defer traceCommit(r)
	return r.raftLog.maybeCommit(entryID{term: r.Term, index: r.trk.Committed()})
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
	for _, id := range sortedProgressIDs(r.trk.Progress) {
		pr := r.trk.Progress[id]
		pr.Inflights = tracker.NewInflights(r.trk.MaxInflight, r.trk.MaxInflightBytes)
		pr.Match = 0
		pr.Next = last + 1
		pr.PendingSnapshot = 0
		pr.RecentActive = false
		pr.MsgAppFlowPaused = false
		pr.BecomeProbe()
		pr.Next = last + 1
		if id == r.id {
			pr.Match = last
			pr.Next = last + 1
			pr.RecentActive = true
		}
	}
	r.pendingConfIndex = 0
	r.uncommittedSize = 0
	option := ReadOnlySafe
	if r.readOnly != nil {
		option = r.readOnly.option
	}
	r.readOnly = newReadOnly(option)
	r.pendingReadIndexMessages = nil
}

func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool) {
	if len(es) == 0 {
		return true
	}
	ents := make([]*pb.Entry, 0, len(es))
	next := r.raftLog.lastIndex() + 1
	for i, e := range es {
		var ent *pb.Entry
		if e == nil {
			ent = &pb.Entry{}
		} else {
			ent = proto.Clone(e).(*pb.Entry)
		}
		ent.Term = new(r.Term)
		ent.Index = new(next + uint64(i))
		ents = append(ents, ent)
	}
	if !r.increaseUncommittedSize(ents) {
		r.logger.Warningf("%x appending new entries to log would exceed uncommitted entry size limit; dropping proposal", r.id)
		return false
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
	if r.pastElectionTimeout() {
		r.electionElapsed = 0
		if err := r.Step(&pb.Message{Type: pb.MsgHup.Enum()}); err != nil {
			r.logger.Debugf("error occurred during election: %v", err)
		}
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			if err := r.Step(&pb.Message{Type: pb.MsgCheckQuorum.Enum()}); err != nil {
				r.logger.Debugf("error occurred during checking sending heartbeat: %v", err)
			}
		}
		if r.state == StateLeader && r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}
	if r.state != StateLeader {
		return
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		if err := r.Step(&pb.Message{Type: pb.MsgBeat.Enum()}); err != nil {
			r.logger.Debugf("error occurred during checking sending heartbeat: %v", err)
		}
	}
}

func (r *raft) becomeFollower(term uint64, lead uint64) {
	if term < r.Term {
		panic(fmt.Sprintf("raft: cannot become follower at term %d below current term %d", term, r.Term))
	}
	r.reset(term)
	r.tick = r.tickElection
	r.step = stepFollower
	r.state = StateFollower
	r.lead = lead
	traceBecomeFollower(r)
	r.logger.Infof("%x became follower at term %d", r.id, r.Term)
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to candidate")
	}
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.step = stepCandidate
	r.state = StateCandidate
	r.Vote = r.id
	traceBecomeCandidate(r)
	r.logger.Infof("%x became candidate at term %d", r.id, r.Term)
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to pre-candidate")
	}
	r.trk.ResetVotes()
	r.tick = r.tickElection
	r.step = stepCandidate
	r.state = StatePreCandidate
	r.lead = None
	traceBecomeCandidate(r)
	r.logger.Infof("%x became pre-candidate at term %d", r.id, r.Term)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		panic("raft: invalid transition from follower to leader")
	}
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.step = stepLeader
	r.state = StateLeader
	r.lead = r.id
	r.pendingConfIndex = r.raftLog.lastIndex()
	traceBecomeLeader(r)
	if !r.appendEntry(&pb.Entry{Data: nil}) {
		panic("raft: leader failed to append noop entry")
	}
	r.logger.Infof("%x became leader at term %d", r.id, r.Term)
}

func (r *raft) hup(t CampaignType) {
	if r.state == StateLeader {
		r.logger.Debugf("%x ignoring MsgHup because already leader", r.id)
		return
	}
	if !r.promotable() {
		r.logger.Warningf("%x is unpromotable and can not campaign", r.id)
		return
	}
	if r.hasUnappliedConfChanges() {
		r.logger.Warningf("%x cannot campaign at term %d since there are still pending configuration changes to apply", r.id, r.Term)
		return
	}
	r.logger.Infof("%x is starting a new election at term %d", r.id, r.Term)
	r.campaign(t)
}

func (r *raft) hasUnappliedConfChanges() bool {
	if r.raftLog.committed <= r.raftLog.applied {
		return false
	}
	found := false
	err := r.raftLog.scan(r.raftLog.applied+1, r.raftLog.committed+1, entryEncodingSize(noLimit), func(ents []*pb.Entry) error {
		for _, ent := range ents {
			if ent.GetType() == pb.EntryConfChange || ent.GetType() == pb.EntryConfChangeV2 {
				found = true
				return errBreak
			}
		}
		return nil
	})
	if err != nil && err != errBreak {
		panic(err)
	}
	return found
}

func (r *raft) campaign(t CampaignType) {
	if !r.promotable() {
		r.logger.Warningf("%x is unpromotable; campaign() should have been called", r.id)
	}
	var msgt pb.MessageType
	var term uint64
	switch t {
	case campaignPreElection:
		r.becomePreCandidate()
		msgt = pb.MsgPreVote
		term = r.Term + 1
	default:
		r.becomeCandidate()
		msgt = pb.MsgVote
		term = r.Term
	}
	last := r.raftLog.lastEntryID()
	respType := voteRespMsgType(msgt)
	voters := r.trk.VoterNodes()
	slices.Sort(voters)
	for _, id := range voters {
		if id == r.id {
			r.send(&pb.Message{
				Type: respType.Enum(),
				To:   new(r.id),
				Term: new(term),
			})
			continue
		}
		m := &pb.Message{
			Type:    msgt.Enum(),
			To:      new(id),
			Term:    new(term),
			LogTerm: new(last.term),
			Index:   new(last.index),
		}
		if t == campaignTransfer {
			m.Context = []byte(campaignTransfer)
		}
		r.logger.Infof("%x [logterm: %d, index: %d] sent %s request to %x at term %d", r.id, last.term, last.index, msgt, id, r.Term)
		r.send(m)
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	r.trk.RecordVote(id, v)
	granted, rejected, result = r.trk.TallyVotes()
	if v {
		r.logger.Infof("%x received %s from %x at term %d", r.id, t, id, r.Term)
	} else {
		r.logger.Infof("%x received %s rejection from %x at term %d", r.id, t, id, r.Term)
	}
	return granted, rejected, result
}

func (r *raft) Step(m *pb.Message) error {
	if m == nil {
		return errors.New("raft: nil message")
	}
	traceReceiveMessage(r, m)
	switch {
	case m.GetTerm() == 0:
	case m.GetTerm() > r.Term:
		if m.GetType() == pb.MsgVote || m.GetType() == pb.MsgPreVote {
			force := bytes.Equal(m.Context, []byte(campaignTransfer))
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if !force && inLease {
				last := r.raftLog.lastEntryID()
				r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] ignored %s from %x [logterm: %d, index: %d] at term %d: lease is not expired (remaining ticks: %d)",
					r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), m.GetTerm(), r.electionTimeout-r.electionElapsed)
				return nil
			}
		}
		switch m.GetType() {
		case pb.MsgPreVote:
		case pb.MsgPreVoteResp:
			if m.GetReject() {
				r.logger.Infof("%x [term: %d] received a %s message with higher term from %x [term: %d]", r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
				r.becomeFollower(m.GetTerm(), None)
			}
		case pb.MsgApp, pb.MsgHeartbeat, pb.MsgSnap:
			r.logger.Infof("%x [term: %d] received a %s message with higher term from %x [term: %d]", r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
			r.becomeFollower(m.GetTerm(), m.GetFrom())
		default:
			r.logger.Infof("%x [term: %d] received a %s message with higher term from %x [term: %d]", r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
			r.becomeFollower(m.GetTerm(), None)
		}
	case m.GetTerm() < r.Term:
		logged := false
		switch m.GetType() {
		case pb.MsgApp, pb.MsgHeartbeat:
			if r.checkQuorum || r.preVote {
				r.send(&pb.Message{
					Type: pb.MsgAppResp.Enum(),
					To:   new(m.GetFrom()),
				})
			}
		case pb.MsgPreVote:
			last := r.raftLog.lastEntryID()
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term)
			logged = true
			reject := true
			r.send(&pb.Message{
				Type:   pb.MsgPreVoteResp.Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(reject),
			})
		case pb.MsgStorageAppendResp:
			if m.GetIndex() != 0 {
				r.logger.Infof("%x [term: %d] ignored entry appends from a %s message with lower term [term: %d]", r.id, r.Term, m.GetType(), m.GetTerm())
				logged = true
			}
			if m.Snapshot != nil {
				r.appliedSnap(m.GetSnapshot())
			}
		}
		if !logged {
			r.logger.Infof("%x [term: %d] ignored a %s message with lower term from %x [term: %d]", r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
		}
		return nil
	}

	switch m.GetType() {
	case pb.MsgHup:
		if r.state != StateLeader {
			t := campaignElection
			if r.preVote {
				t = campaignPreElection
			}
			r.hup(t)
		}
		return nil
	case pb.MsgStorageAppendResp:
		if m.GetIndex() != 0 {
			r.raftLog.stableTo(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
		}
		if m.Snapshot != nil {
			r.appliedSnap(m.GetSnapshot())
		}
		return nil
	case pb.MsgStorageApplyResp:
		if m.Snapshot != nil {
			r.appliedSnap(m.GetSnapshot())
		}
		if len(m.GetEntries()) != 0 {
			ents := m.GetEntries()
			last := ents[len(ents)-1].GetIndex()
			r.appliedTo(last, entsSize(ents))
			r.reduceUncommittedSize(payloadsSize(ents))
		}
		return nil
	case pb.MsgVote, pb.MsgPreVote:
		canVote := r.Vote == m.GetFrom() || (r.Vote == None && r.lead == None) || (m.GetType() == pb.MsgPreVote && m.GetTerm() > r.Term)
		grant := canVote && r.raftLog.isUpToDate(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
		respType := voteRespMsgType(m.GetType())
		lastID := r.raftLog.lastEntryID()
		candLastID := entryID{term: m.GetLogTerm(), index: m.GetIndex()}
		if grant {
			if m.GetType() == pb.MsgVote {
				r.electionElapsed = 0
				r.Vote = m.GetFrom()
			}
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] cast %s for %x [logterm: %d, index: %d] at term %d",
				r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			r.send(&pb.Message{
				Type: respType.Enum(),
				To:   new(m.GetFrom()),
				Term: new(m.GetTerm()),
			})
		} else {
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			reject := true
			r.send(&pb.Message{
				Type:   respType.Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(reject),
			})
		}
		return nil
	}
	return r.step(r, m)
}

func stepLeader(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgBeat:
		r.bcastHeartbeat()
		return nil
	case pb.MsgCheckQuorum:
		if !r.trk.QuorumActive() {
			r.logger.Warningf("%x stepped down to follower since quorum is not active", r.id)
			r.becomeFollower(r.Term, None)
			return nil
		}
		for _, id := range sortedProgressIDs(r.trk.Progress) {
			if id == r.id {
				continue
			}
			r.trk.Progress[id].RecentActive = false
		}
		return nil
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			r.logger.Panicf("%x stepped empty MsgProp", r.id)
			return nil
		}
		if r.trk.Progress[r.id] == nil {
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			r.logger.Debugf("%x [term %d] transfer leadership to %x is in progress; dropping proposal", r.id, r.Term, r.leadTransferee)
			return ErrProposalDropped
		}
		ents := make([]*pb.Entry, len(m.GetEntries()))
		for i, ent := range m.GetEntries() {
			ents[i] = proto.Clone(ent).(*pb.Entry)
			switch ents[i].GetType() {
			case pb.EntryConfChange, pb.EntryConfChangeV2:
				cc, cci, err := decodeConfChangeEntry(ents[i])
				if err != nil {
					panic(err)
				}
				if !r.disableConfChangeValidation {
					alreadyPending := r.pendingConfIndex > r.raftLog.applied
					alreadyJoint := len(r.trk.Config.Voters[1]) > 0
					wantsLeaveJoint := len(cc.GetChanges()) == 0
					var refused string
					switch {
					case alreadyPending:
						refused = fmt.Sprintf("possible unapplied conf change at index %d", r.pendingConfIndex)
					case alreadyJoint && !wantsLeaveJoint:
						refused = "must leave joint config before proposing additional changes"
					case !alreadyJoint && wantsLeaveJoint:
						refused = "not in joint config"
					}
					if refused != "" {
						r.logger.Infof("%x ignoring conf change %s at config %s: %s", r.id, DescribeConfChange(cci), r.trk.Config, refused)
						ents[i].Type = pb.EntryNormal.Enum()
						ents[i].Data = nil
						continue
					}
				}
				r.pendingConfIndex = r.raftLog.lastIndex() + uint64(i) + 1
				traceChangeConfEvent(cci, r)
			}
		}
		if !r.appendEntry(ents...) {
			return ErrProposalDropped
		}
		r.bcastAppend()
		return nil
	case pb.MsgReadIndex:
		if r.trk.IsSingleton() {
			if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp.GetTo() != None {
				r.send(resp)
			}
			return nil
		}
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, proto.Clone(m).(*pb.Message))
			return nil
		}
		sendMsgReadIndexResponse(r, m)
		return nil
	case pb.MsgAppResp:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			r.logger.Debugf("%x no progress available for %x", r.id, m.GetFrom())
			return nil
		}
		pr.RecentActive = true
		if m.GetReject() {
			hint := m.GetRejectHint()
			if m.GetLogTerm() > 0 {
				hint, _ = r.raftLog.findConflictByTerm(m.GetRejectHint(), m.GetLogTerm())
			}
			if pr.MaybeDecrTo(m.GetIndex(), hint) && m.GetFrom() != r.id {
				r.logger.Debugf("%x received MsgAppResp(rejected, hint: (index %d, term %d)) from %x for index %d", r.id, m.GetRejectHint(), m.GetLogTerm(), m.GetFrom(), m.GetIndex())
				r.logger.Debugf("%x decreased progress of %x to [%s]", r.id, m.GetFrom(), pr)
				r.maybeSendAppend(m.GetFrom(), true)
			}
			return nil
		}
		index := m.GetIndex()
		updated := pr.MaybeUpdate(index)
		accepted := updated || (pr.Match == index && pr.State == tracker.StateProbe)
		if !accepted {
			return nil
		}
		switch pr.State {
		case tracker.StateProbe:
			pr.BecomeReplicate()
		case tracker.StateSnapshot:
			if pr.Match+1 >= r.raftLog.firstIndex() {
				pr.BecomeProbe()
				pr.BecomeReplicate()
				r.logger.Debugf("%x recovered from needing snapshot, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
			}
		case tracker.StateReplicate:
			pr.Inflights.FreeLE(index)
		}
		committed := r.maybeCommit()
		if committed {
			releasePendingReadIndexMessages(r)
			r.bcastAppend()
		} else if m.GetFrom() != r.id && pr.CanBumpCommit(r.raftLog.committed) {
			r.sendAppend(m.GetFrom())
		}
		if m.GetFrom() != r.id {
			for r.maybeSendAppend(m.GetFrom(), false) {
			}
		}
		if r.leadTransferee == m.GetFrom() && pr.Match == r.raftLog.lastIndex() {
			r.logger.Infof("%x sent MsgTimeoutNow to %x after received MsgAppResp", r.id, m.GetFrom())
			r.sendTimeoutNow(m.GetFrom())
		}
		return nil
	case pb.MsgHeartbeatResp:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			return nil
		}
		pr.RecentActive = true
		pr.MsgAppFlowPaused = false
		if pr.Match < r.raftLog.lastIndex() || pr.State == tracker.StateProbe {
			r.sendAppend(m.GetFrom())
		}
		if r.readOnly.option == ReadOnlySafe && len(m.Context) > 0 {
			r.readOnly.recvAck(m.GetFrom(), m.Context)
			for _, rs := range r.readOnly.maybeAdvance(r.trk.Voters) {
				if resp := r.responseToReadIndexReq(rs.req, rs.index); resp.GetTo() != None {
					r.send(resp)
				}
			}
		}
		return nil
	case pb.MsgUnreachable:
		pr := r.trk.Progress[m.GetFrom()]
		if pr != nil {
			r.logger.Debugf("%x failed to send message to %x because it is unreachable [%s]", r.id, m.GetFrom(), pr)
			if pr.State == tracker.StateReplicate {
				pr.BecomeProbe()
			}
		}
		return nil
	case pb.MsgSnapStatus:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil || pr.State != tracker.StateSnapshot {
			return nil
		}
		if m.GetReject() {
			pr.PendingSnapshot = 0
			pr.BecomeProbe()
			r.logger.Debugf("%x snapshot failed, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
			return nil
		}
		pr.BecomeProbe()
		r.logger.Debugf("%x snapshot succeeded, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
		r.sendAppend(m.GetFrom())
		return nil
	case pb.MsgTransferLeader:
		transferee := m.GetFrom()
		if transferee == None {
			return nil
		}
		if transferee == r.id {
			r.logger.Debugf("%x is already leader. Ignored transferring leadership to self", r.id)
			return nil
		}
		pr := r.trk.Progress[transferee]
		if pr == nil {
			return nil
		}
		if pr.IsLearner {
			r.logger.Debugf("%x is learner. Ignored transferring leadership", r.id)
			return nil
		}
		if r.leadTransferee == transferee {
			r.logger.Infof("%x [term %d] transfer leadership to %x is in progress, ignores request to same node %x", r.id, r.Term, r.leadTransferee, r.leadTransferee)
			return nil
		}
		if r.leadTransferee != None && r.leadTransferee != transferee {
			r.logger.Infof("%x [term %d] abort previous transferring leadership to %x", r.id, r.Term, r.leadTransferee)
			r.abortLeaderTransfer()
		}
		r.leadTransferee = transferee
		r.logger.Infof("%x [term %d] starts to transfer leadership to %x", r.id, r.Term, r.leadTransferee)
		r.electionElapsed = 0
		if pr.Match == r.raftLog.lastIndex() {
			r.logger.Infof("%x sends MsgTimeoutNow to %x immediately as %x already has up-to-date log", r.id, r.leadTransferee, r.leadTransferee)
			r.sendTimeoutNow(transferee)
		} else {
			r.sendAppend(transferee)
		}
		return nil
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
		granted := !m.GetReject()
		gr, rj, result := r.poll(m.GetFrom(), m.GetType(), granted)
		r.logger.Infof("%x has received %d %s votes and %d vote rejections", r.id, gr, m.GetType(), rj)
		switch result {
		case quorum.VoteWon:
			if r.state == StatePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgTimeoutNow:
		r.logger.Debugf("%x [term %d state %v] ignored MsgTimeoutNow from %x", r.id, r.Term, r.state, m.GetFrom())
	}
	return nil
}

func stepFollower(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping proposal", r.id, r.Term)
			return ErrProposalDropped
		}
		if r.disableProposalForwarding {
			r.logger.Infof("%x not forwarding to leader %x at term %d; dropping proposal", r.id, r.lead, r.Term)
			return ErrProposalDropped
		}
		cp := proto.Clone(m).(*pb.Message)
		cp.To = new(r.lead)
		r.send(cp)
	case pb.MsgReadIndex:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping index reading msg", r.id, r.Term)
			return nil
		}
		cp := proto.Clone(m).(*pb.Message)
		cp.To = new(r.lead)
		r.send(cp)
	case pb.MsgReadIndexResp:
		if len(m.GetEntries()) == 1 {
			r.readStates = append(r.readStates, ReadState{Index: m.GetIndex(), RequestCtx: m.GetEntries()[0].Data})
		} else {
			r.logger.Errorf("%x invalid format of MsgReadIndexResp from %x, entries count: %d", r.id, m.GetFrom(), len(m.GetEntries()))
		}
	case pb.MsgForgetLeader:
		if r.readOnly.option != ReadOnlyLeaseBased {
			r.logger.Infof("%x forgetting leader %x at term %d", r.id, r.lead, r.Term)
			r.lead = None
		} else {
			r.logger.Errorf("ignoring MsgForgetLeader due to ReadOnlyLeaseBased")
		}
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
			cp := proto.Clone(m).(*pb.Message)
			cp.To = new(r.lead)
			r.send(cp)
		} else {
			r.logger.Infof("%x no leader at term %d; dropping leader transfer msg", r.id, r.Term)
		}
	case pb.MsgTimeoutNow:
		r.logger.Infof("%x [term %d] received MsgTimeoutNow from %x and starts an election to get leadership.", r.id, r.Term, m.GetFrom())
		r.hup(campaignTransfer)
	}
	return nil
}

func logSliceFromMsgApp(m *pb.Message) logSlice {
	return logSlice{
		term:    m.GetTerm(),
		prev:    entryID{term: m.GetLogTerm(), index: m.GetIndex()},
		entries: m.GetEntries(),
	}
}

func (r *raft) handleAppendEntries(m *pb.Message) {
	if m.GetIndex() < r.raftLog.committed {
		index := r.raftLog.committed
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(index),
		})
		return
	}
	lastnewi, ok := r.raftLog.maybeAppend(logSliceFromMsgApp(m), m.GetCommit())
	if ok {
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(lastnewi),
		})
		return
	}
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(m.GetIndex(), m.GetLogTerm())
	t, err := r.raftLog.term(m.GetIndex())
	t = r.raftLog.zeroTermOnOutOfBounds(t, err)
	r.logger.Debugf("%x [logterm: %d, index: %d] rejected MsgApp [logterm: %d, index: %d] from %x",
		r.id, t, m.GetIndex(), m.GetLogTerm(), m.GetIndex(), m.GetFrom())
	reject := true
	r.send(&pb.Message{
		Type:       pb.MsgAppResp.Enum(),
		To:         new(m.GetFrom()),
		Index:      new(m.GetIndex()),
		Reject:     new(reject),
		RejectHint: new(hintIndex),
		LogTerm:    new(hintTerm),
	})
}

func (r *raft) handleHeartbeat(m *pb.Message) {
	r.raftLog.commitTo(m.GetCommit())
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeatResp.Enum(),
		To:      new(m.GetFrom()),
		Context: m.Context,
	})
}

func (r *raft) handleSnapshot(m *pb.Message) {
	s := pb.EnsureSnapshot(m.GetSnapshot())
	meta := s.GetMetadata()
	sindex := meta.GetIndex()
	sterm := meta.GetTerm()
	restored := r.restore(s)
	if restored {
		r.logger.Infof("%x [commit: %d] restored snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, sindex, sterm)
	} else {
		r.logger.Infof("%x [commit: %d] ignored snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, sindex, sterm)
	}
	index := r.raftLog.committed
	r.send(&pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		To:    new(m.GetFrom()),
		Index: new(index),
	})
}

func (r *raft) restore(s *pb.Snapshot) bool {
	s = pb.EnsureSnapshot(s)
	meta := s.GetMetadata()
	index := meta.GetIndex()
	term := meta.GetTerm()
	id := entryID{term: term, index: index}
	if r.state != StateFollower {
		r.logger.Warningf("%x attempted to restore snapshot as leader; should never happen", r.id)
		r.becomeFollower(r.Term+1, None)
		return false
	}
	if index <= r.raftLog.committed {
		return false
	}
	cs := pb.EnsureConfState(meta.GetConfState())
	if !confStateContains(cs, r.id) {
		r.logger.Warningf("%x attempted to restore snapshot but it is not in the ConfState %v; should never happen", r.id, cs)
		return false
	}
	last := r.raftLog.lastEntryID()
	if r.raftLog.matchTerm(id) {
		r.raftLog.commitTo(index)
		r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] fast-forwarded commit to snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
		return false
	}
	changer := confchange.Changer{Tracker: r.trk, LastIndex: index}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		return false
	}
	r.raftLog.restore(s)
	r.switchToConfig(cfg, prs)
	r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] restored snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
	return true
}

func (r *raft) promotable() bool {
	pr := r.trk.Progress[r.id]
	return pr != nil && !pr.IsLearner && !r.raftLog.hasNextOrInProgressSnapshot()
}

func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState {
	if cc == nil {
		cc = &pb.ConfChangeV2{}
	}
	traceChangeConfEvent(cc, r)
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	var (
		cfg tracker.Config
		prs tracker.ProgressMap
		err error
	)
	if cc.LeaveJoint() {
		cfg, prs, err = changer.LeaveJoint()
	} else if autoLeave, ok := cc.EnterJoint(); ok {
		cfg, prs, err = changer.EnterJoint(autoLeave, cc.GetChanges()...)
	} else {
		cfg, prs, err = changer.Simple(cc.GetChanges()...)
	}
	if err != nil {
		panic(err)
	}
	return r.switchToConfig(cfg, prs)
}

func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	pending := r.pendingConfIndex
	r.trk.Config = cfg
	r.trk.Progress = trk
	r.pendingConfIndex = pending
	if pr := r.trk.Progress[r.id]; pr != nil {
		r.isLearner = pr.IsLearner
	} else {
		r.isLearner = false
	}
	if r.state == StateLeader {
		if !isVoter(cfg, r.id) || r.isLearner {
			if r.stepDownOnRemoval {
				r.becomeFollower(r.Term, None)
				r.pendingConfIndex = pending
			}
		}
		if r.state == StateLeader {
			if r.maybeCommit() {
				releasePendingReadIndexMessages(r)
			}
			r.bcastAppend()
			if r.leadTransferee != None && !isVoter(cfg, r.leadTransferee) {
				r.abortLeaderTransfer()
			}
		}
	}
	cs := r.trk.ConfState()
	traceConfChangeEvent(cfg, r)
	r.logger.Infof("%x switched to configuration %s", r.id, r.trk.Config)
	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state == nil {
		return
	}
	commit := state.GetCommit()
	if commit > r.raftLog.lastIndex() {
		r.logger.Panicf("%x state.commit %d is out of range [%d, %d]", r.id, state.GetCommit(), r.raftLog.committed, r.raftLog.lastIndex())
	}
	r.Term = state.GetTerm()
	r.Vote = state.GetVote()
	r.raftLog.commitTo(commit)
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
	t, err := r.raftLog.term(r.raftLog.committed)
	t = r.raftLog.zeroTermOnOutOfBounds(t, err)
	return t == r.Term
}

func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message {
	var ctx []byte
	if len(req.GetEntries()) > 0 {
		ctx = req.GetEntries()[0].Data
	} else {
		ctx = req.Context
	}
	if req.GetFrom() == None || req.GetFrom() == r.id {
		r.readStates = append(r.readStates, ReadState{Index: readIndex, RequestCtx: ctx})
		return &pb.Message{}
	}
	return &pb.Message{
		Type:  pb.MsgReadIndexResp.Enum(),
		To:    new(req.GetFrom()),
		Index: new(readIndex),
		Entries: []*pb.Entry{
			{Data: ctx},
		},
	}
}

func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	s := payloadsSize(ents)
	if r.uncommittedSize > 0 && s > 0 {
		if r.uncommittedSize > r.maxUncommittedSize || s > r.maxUncommittedSize-r.uncommittedSize {
			return false
		}
	}
	r.uncommittedSize += s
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
	if len(r.pendingReadIndexMessages) == 0 {
		return
	}
	if !r.committedEntryInCurrentTerm() {
		r.logger.Errorf("pending MsgReadIndex should be released only after first commit in current term")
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

func sortedProgressIDs(prs tracker.ProgressMap) []uint64 {
	ids := make([]uint64, 0, len(prs))
	for id := range prs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func decodeConfChangeEntry(ent *pb.Entry) (*pb.ConfChangeV2, pb.ConfChangeI, error) {
	switch ent.GetType() {
	case pb.EntryConfChange:
		cc := &pb.ConfChange{}
		if err := proto.Unmarshal(ent.Data, cc); err != nil {
			return nil, nil, err
		}
		return cc.AsV2(), cc, nil
	case pb.EntryConfChangeV2:
		cc := &pb.ConfChangeV2{}
		if err := proto.Unmarshal(ent.Data, cc); err != nil {
			return nil, nil, err
		}
		return cc, cc, nil
	default:
		return &pb.ConfChangeV2{}, &pb.ConfChangeV2{}, nil
	}
}

func isVoter(cfg tracker.Config, id uint64) bool {
	if _, ok := cfg.Voters[0][id]; ok {
		return true
	}
	if _, ok := cfg.Voters[1][id]; ok {
		return true
	}
	return false
}

func confStateContains(cs *pb.ConfState, id uint64) bool {
	for _, voter := range cs.GetVoters() {
		if voter == id {
			return true
		}
	}
	for _, voter := range cs.GetVotersOutgoing() {
		if voter == id {
			return true
		}
	}
	for _, learner := range cs.GetLearners() {
		if learner == id {
			return true
		}
	}
	return false
}
