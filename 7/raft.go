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

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}
	if IsLocalMsgTarget(c.ID) {
		return fmt.Errorf("cannot use local target %x as id", c.ID)
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		return errors.New("max inflight messages must be greater than 0")
	}
	if c.MaxInflightBytes != 0 && c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("max inflight bytes must be greater than or equal to max message size")
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("CheckQuorum must be enabled when ReadOnlyOption is ReadOnlyLeaseBased")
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

	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err)
	}

	raftlog := newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady))
	r := &raft{
		id:                          c.ID,
		raftLog:                     raftlog,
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

	cfg, prs, err := confchange.Restore(confchange.Changer{
		Tracker:   r.trk,
		LastIndex: r.raftLog.lastIndex(),
	}, cs)
	if err != nil {
		panic(err)
	}
	restoredCS := r.switchToConfig(cfg, prs)
	assertConfStatesEquivalent(r.logger, cs, restoredCS)

	if hs != nil && !IsEmptyHardState(hs) {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		r.raftLog.appliedTo(c.Applied, 0)
	}

	r.becomeFollower(r.Term, None)

	nodes := r.trk.VoterNodes()
	nodesStrs := make([]string, len(nodes))
	for i, id := range nodes {
		nodesStrs[i] = fmt.Sprintf("%x", id)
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
	switch m.GetType() {
	case pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
		if m.GetTerm() == 0 {
			r.logger.Panicf("term should be set when sending %s", m.GetType())
		}
	default:
		if m.GetTerm() != 0 {
			r.logger.Panicf("term should not be set when sending %s (was %d)", m.GetType(), m.GetTerm())
		}
		if !IsLocalMsg(m.GetType()) && m.GetType() != pb.MsgProp && m.GetType() != pb.MsgReadIndex {
			m.Term = new(r.Term)
		}
	}
	if m.GetFrom() == None {
		m.From = new(r.id)
	}

	traceSendMessage(r, m)

	switch m.GetType() {
	case pb.MsgAppResp, pb.MsgVoteResp, pb.MsgPreVoteResp:
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
	default:
		if m.GetTo() == r.id {
			r.logger.Panicf("message should not be self-addressed when sending %s", m.GetType())
		}
		r.msgs = append(r.msgs, m)
	}
}

func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.trk.Progress[to]
	if pr.IsPaused() {
		return false
	}

	prevIndex := pr.Next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil {
		return r.maybeSendSnapshot(to, pr)
	}

	var ents []*pb.Entry
	if !(pr.State == tracker.StateReplicate && pr.Inflights.Full()) {
		if r.maxMsgSize == 0 {
			lastIndex := r.raftLog.lastIndex()
			if pr.Next <= lastIndex {
				ents, err = r.raftLog.slice(pr.Next, pr.Next+1, entryEncodingSize(noLimit))
				if err != nil {
					return r.maybeSendSnapshot(to, pr)
				}
			}
		} else {
			ents, err = r.raftLog.entries(pr.Next, r.maxMsgSize)
			if err != nil {
				return r.maybeSendSnapshot(to, pr)
			}
		}
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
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
	if len(ents) > 0 {
		pr.SentEntries(len(ents), uint64(entsSize(ents)))
	}
	pr.SentCommit(r.raftLog.committed)
	return true
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if !pr.RecentActive {
		r.logger.Debugf("ignore sending snapshot to %x since it is not recently active", to)
		return false
	}

	snap, err := r.raftLog.snapshot()
	if err == ErrSnapshotTemporarilyUnavailable {
		r.logger.Debugf("%x failed to send snapshot to %x because snapshot is temporarily unavailable", r.id, to)
		return false
	}
	if err != nil {
		panic(err)
	}
	if IsEmptySnap(snap) {
		panic("need non-empty snapshot")
	}

	snap = pb.EnsureSnapshot(snap)
	meta := snap.GetMetadata()
	sindex, sterm := meta.GetIndex(), meta.GetTerm()
	r.logger.Debugf("%x [firstindex: %d, commit: %d] sent snapshot[index: %d, term: %d] to %x [%s]",
		r.id, r.raftLog.firstIndex(), r.raftLog.committed, sindex, sterm, to, pr)
	pr.BecomeSnapshot(sindex)
	r.logger.Debugf("%x paused sending replication messages to %x [%s]", r.id, to, pr)
	r.send(&pb.Message{
		Type:     pb.MsgSnap.Enum(),
		To:       new(to),
		Snapshot: snap,
	})
	return true
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	pr := r.trk.Progress[to]
	commit := r.raftLog.committed
	if pr.Match < commit {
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
	ids := make([]uint64, 0, len(r.trk.Progress))
	for id := range r.trk.Progress {
		if id != r.id {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		r.sendAppend(id)
	}
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	ids := make([]uint64, 0, len(r.trk.Progress))
	for id := range r.trk.Progress {
		if id != r.id {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		r.sendHeartbeat(id, ctx)
	}
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	newApplied := index
	if oldApplied > newApplied {
		newApplied = oldApplied
	}
	r.raftLog.appliedTo(newApplied, size)
	if r.state == StateLeader && r.trk.Config.AutoLeave && newApplied >= r.pendingConfIndex {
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

	lastIndex := r.raftLog.lastIndex()
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		pr.Inflights = tracker.NewInflights(r.trk.MaxInflight, r.trk.MaxInflightBytes)
		pr.BecomeProbe()
		pr.Match = 0
		pr.Next = lastIndex + 1
		pr.RecentActive = false
		if id == r.id {
			pr.Match = lastIndex
			pr.Next = lastIndex + 1
			pr.RecentActive = true
		}
	})

	r.pendingConfIndex = 0
	r.uncommittedSize = 0
	if r.readOnly != nil {
		r.readOnly = newReadOnly(r.readOnly.option)
	}
	r.pendingReadIndexMessages = nil
}

func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool) {
	li := r.raftLog.lastIndex()
	ents := make([]*pb.Entry, len(es))
	for i := range es {
		ents[i] = proto.Clone(es[i]).(*pb.Entry)
		term := r.Term
		index := li + 1 + uint64(i)
		ents[i].Term = new(term)
		ents[i].Index = new(index)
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
		if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgHup.Enum()}); err != nil {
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
			if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgCheckQuorum.Enum()}); err != nil {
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
		if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgBeat.Enum()}); err != nil {
			r.logger.Debugf("error occurred during checking sending heartbeat: %v", err)
		}
	}
}

func (r *raft) becomeFollower(term uint64, lead uint64) {
	r.step = stepFollower
	r.reset(term)
	r.tick = r.tickElection
	r.lead = lead
	r.state = StateFollower
	traceBecomeFollower(r)
	r.logger.Infof("%x became follower at term %d", r.id, r.Term)
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("invalid transition [leader -> candidate]")
	}
	r.step = stepCandidate
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.Vote = r.id
	r.state = StateCandidate
	traceBecomeCandidate(r)
	r.logger.Infof("%x became candidate at term %d", r.id, r.Term)
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("invalid transition [leader -> pre-candidate]")
	}
	r.step = stepCandidate
	r.trk.ResetVotes()
	r.tick = r.tickElection
	r.lead = None
	r.state = StatePreCandidate
	traceBecomeCandidate(r)
	r.logger.Infof("%x became pre-candidate at term %d", r.id, r.Term)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		panic("invalid transition [follower -> leader]")
	}
	r.step = stepLeader
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.lead = r.id
	r.state = StateLeader
	pr := r.trk.Progress[r.id]
	pr.BecomeReplicate()
	pr.RecentActive = true
	r.pendingConfIndex = r.raftLog.lastIndex()
	traceBecomeLeader(r)
	if !r.appendEntry(&pb.Entry{Data: nil}) {
		panic("empty entry was dropped")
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
	if r.raftLog.applied >= r.raftLog.committed {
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
	if err != nil && !errors.Is(err, errBreak) {
		panic(err)
	}
	return found
}

func (r *raft) campaign(t CampaignType) {
	if !r.promotable() {
		r.logger.Warningf("%x is unpromotable; campaign() should have been called", r.id)
		return
	}

	var term uint64
	var voteMsg pb.MessageType
	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = pb.MsgPreVote
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = pb.MsgVote
		term = r.Term
	}

	resp := voteRespMsgType(voteMsg)
	r.send(&pb.Message{
		Type: resp.Enum(),
		To:   new(r.id),
		Term: new(term),
	})

	last := r.raftLog.lastEntryID()
	nodes := r.trk.VoterNodes()
	for _, id := range nodes {
		if id == r.id {
			continue
		}
		r.logger.Infof("%x [logterm: %d, index: %d] sent %s request to %x at term %d",
			r.id, last.term, last.index, voteMsg, id, r.Term)
		ctx := []byte(nil)
		if t == campaignTransfer {
			ctx = []byte(string(campaignTransfer))
		}
		r.send(&pb.Message{
			Type:    voteMsg.Enum(),
			To:      new(id),
			Term:    new(term),
			LogTerm: new(last.term),
			Index:   new(last.index),
			Context: ctx,
		})
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	if v {
		r.logger.Infof("%x received %s from %x at term %d", r.id, t, id, r.Term)
	} else {
		r.logger.Infof("%x received %s rejection from %x at term %d", r.id, t, id, r.Term)
	}
	r.trk.RecordVote(id, v)
	return r.trk.TallyVotes()
}

func (r *raft) Step(m *pb.Message) error {
	if m == nil {
		return errors.New("nil message")
	}
	traceReceiveMessage(r, m)

	switch {
	case m.GetTerm() == 0:
	case m.GetTerm() > r.Term:
		if m.GetType() == pb.MsgVote || m.GetType() == pb.MsgPreVote {
			force := bytes.Equal(m.Context, []byte(string(campaignTransfer)))
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if !force && inLease {
				last := r.raftLog.lastEntryID()
				r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] ignored %s from %x [logterm: %d, index: %d] at term %d: lease is not expired (remaining ticks: %d)",
					r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term, r.electionTimeout-r.electionElapsed)
				return nil
			}
		}
		if m.GetType() != pb.MsgPreVote && !(m.GetType() == pb.MsgPreVoteResp && !m.GetReject()) {
			r.logger.Infof("%x [term: %d] received a %s message with higher term from %x [term: %d]",
				r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
			lead := None
			if m.GetType() == pb.MsgApp || m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgSnap {
				lead = m.GetFrom()
			}
			r.becomeFollower(m.GetTerm(), lead)
		}
	case m.GetTerm() < r.Term:
		if (r.checkQuorum || r.preVote) && (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgApp) {
			r.send(&pb.Message{
				Type: pb.MsgAppResp.Enum(),
				To:   new(m.GetFrom()),
			})
			return nil
		}
		if m.GetType() == pb.MsgPreVote {
			last := r.raftLog.lastEntryID()
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term)
			reject := true
			r.send(&pb.Message{
				Type:   pb.MsgPreVoteResp.Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(reject),
			})
			return nil
		}
		if m.GetType() == pb.MsgStorageAppendResp {
			if m.GetIndex() != 0 {
				r.logger.Infof("%x [term: %d] ignored entry appends from a %s message with lower term [term: %d]",
					r.id, r.Term, m.GetType(), m.GetTerm())
			}
			if !IsEmptySnap(m.Snapshot) {
				r.appliedSnap(m.Snapshot)
			}
			return nil
		}
		r.logger.Infof("%x [term: %d] ignored a %s message with lower term from %x [term: %d]",
			r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
		return nil
	}

	switch m.GetType() {
	case pb.MsgHup:
		if r.preVote {
			r.hup(campaignPreElection)
		} else {
			r.hup(campaignElection)
		}
		return nil
	case pb.MsgStorageAppendResp:
		if m.GetIndex() != 0 {
			r.raftLog.stableTo(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
		}
		if !IsEmptySnap(m.Snapshot) {
			r.appliedSnap(m.Snapshot)
		}
		r.msgs = append(r.msgs, m.Responses...)
		return nil
	case pb.MsgStorageApplyResp:
		if len(m.GetEntries()) > 0 {
			ents := m.GetEntries()
			last := ents[len(ents)-1]
			r.appliedTo(last.GetIndex(), entsSize(ents))
			r.reduceUncommittedSize(payloadsSize(ents))
		}
		if !IsEmptySnap(m.Snapshot) {
			r.appliedSnap(m.Snapshot)
		}
		return nil
	case pb.MsgVote, pb.MsgPreVote:
		canVote := r.Vote == m.GetFrom() ||
			(r.Vote == None && r.lead == None) ||
			(m.GetType() == pb.MsgPreVote && m.GetTerm() > r.Term)
		candLastID := entryID{term: m.GetLogTerm(), index: m.GetIndex()}
		lastID := r.raftLog.lastEntryID()
		if canVote && r.raftLog.isUpToDate(candLastID) {
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] cast %s for %x [logterm: %d, index: %d] at term %d",
				r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			r.send(&pb.Message{
				Type: voteRespMsgType(m.GetType()).Enum(),
				To:   new(m.GetFrom()),
				Term: new(m.GetTerm()),
			})
			if m.GetType() == pb.MsgVote {
				r.Vote = m.GetFrom()
				r.electionElapsed = 0
			}
		} else {
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			reject := true
			r.send(&pb.Message{
				Type:   voteRespMsgType(m.GetType()).Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(reject),
			})
		}
		return nil
	default:
		return r.step(r, m)
	}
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
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if id != r.id {
				pr.RecentActive = false
			}
		})
		return nil
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			r.logger.Panicf("%x stepped empty MsgProp", r.id)
		}
		if r.trk.Progress[r.id] == nil {
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			r.logger.Debugf("%x [term %d] transfer leadership to %x is in progress; dropping proposal", r.id, r.Term, r.leadTransferee)
			return ErrProposalDropped
		}
		ents := append([]*pb.Entry(nil), m.GetEntries()...)
		for i, ent := range ents {
			if ent.GetType() != pb.EntryConfChange && ent.GetType() != pb.EntryConfChangeV2 {
				continue
			}
			cc, err := confChangeFromEntry(ent)
			if err != nil {
				panic(err)
			}
			if !r.disableConfChangeValidation {
				if failedCheck := r.confChangeCheckFailure(cc); failedCheck != "" {
					r.logger.Infof("%x ignoring conf change %s at config %s: %s",
						r.id, DescribeConfChange(cc), r.trk.Config, failedCheck)
					normal := proto.Clone(ent).(*pb.Entry)
					normal.Type = pb.EntryNormal.Enum()
					normal.Data = nil
					ents[i] = normal
					continue
				}
			}
			r.pendingConfIndex = r.raftLog.lastIndex() + uint64(i) + 1
			traceChangeConfEvent(cc, r)
		}
		if !r.appendEntry(ents...) {
			return ErrProposalDropped
		}
		r.bcastAppend()
		return nil
	case pb.MsgReadIndex:
		if r.trk.IsSingleton() {
			resp := r.responseToReadIndexReq(m, r.raftLog.committed)
			if resp.GetTo() != None {
				r.send(resp)
			}
			return nil
		}
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, m)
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
			nextProbeIdx := m.GetRejectHint()
			if m.GetLogTerm() > 0 {
				nextProbeIdx, _ = r.raftLog.findConflictByTerm(m.GetRejectHint(), m.GetLogTerm())
			}
			if pr.MaybeDecrTo(m.GetIndex(), nextProbeIdx) {
				if pr.State == tracker.StateReplicate {
					pr.BecomeProbe()
				}
				r.logger.Debugf("%x received MsgAppResp(rejected, hint: (index %d, term %d)) from %x for index %d",
					r.id, m.GetRejectHint(), m.GetLogTerm(), m.GetFrom(), m.GetIndex())
				r.logger.Debugf("%x decreased progress of %x to [%s]", r.id, m.GetFrom(), pr)
				r.sendAppend(m.GetFrom())
			}
			return nil
		}

		accepted := pr.MaybeUpdate(m.GetIndex()) || (pr.Match == m.GetIndex() && pr.State == tracker.StateProbe)
		if accepted {
			switch pr.State {
			case tracker.StateProbe:
				pr.BecomeReplicate()
			case tracker.StateSnapshot:
				if pr.Match+1 >= r.raftLog.firstIndex() {
					r.logger.Debugf("%x recovered from needing snapshot, resumed sending replication messages to %x [%s]",
						r.id, m.GetFrom(), pr)
					pr.BecomeProbe()
					pr.BecomeReplicate()
				}
			case tracker.StateReplicate:
				pr.Inflights.FreeLE(m.GetIndex())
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
			if m.GetFrom() == r.leadTransferee && pr.Match == r.raftLog.lastIndex() {
				r.sendTimeoutNow(m.GetFrom())
				r.logger.Infof("%x sent MsgTimeoutNow to %x after received MsgAppResp", r.id, m.GetFrom())
			}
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
				resp := r.responseToReadIndexReq(rs.req, rs.index)
				if resp.GetTo() != None {
					r.send(resp)
				}
			}
		}
		return nil
	case pb.MsgUnreachable:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil {
			return nil
		}
		if pr.State == tracker.StateReplicate {
			pr.BecomeProbe()
		}
		r.logger.Debugf("%x failed to send message to %x because it is unreachable [%s]", r.id, m.GetFrom(), pr)
		return nil
	case pb.MsgSnapStatus:
		pr := r.trk.Progress[m.GetFrom()]
		if pr == nil || pr.State != tracker.StateSnapshot {
			return nil
		}
		if !m.GetReject() {
			pr.BecomeProbe()
			r.logger.Debugf("%x snapshot succeeded, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
		} else {
			pr.PendingSnapshot = 0
			pr.BecomeProbe()
			r.logger.Debugf("%x snapshot failed, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
		}
		pr.MsgAppFlowPaused = true
		return nil
	case pb.MsgTransferLeader:
		leadTransferee := m.GetFrom()
		if r.leadTransferee != None {
			if r.leadTransferee == leadTransferee {
				r.logger.Infof("%x [term %d] transfer leadership to %x is in progress, ignores request to same node %x",
					r.id, r.Term, r.leadTransferee, r.leadTransferee)
				return nil
			}
			lastLeadTransferee := r.leadTransferee
			r.abortLeaderTransfer()
			r.logger.Infof("%x [term %d] abort previous transferring leadership to %x", r.id, r.Term, lastLeadTransferee)
		}
		if leadTransferee == r.id {
			r.logger.Debugf("%x is already leader. Ignored transferring leadership to self", r.id)
			return nil
		}
		pr := r.trk.Progress[leadTransferee]
		if pr == nil {
			return nil
		}
		if pr.IsLearner {
			r.logger.Debugf("%x is learner. Ignored transferring leadership", r.id)
			return nil
		}
		r.leadTransferee = leadTransferee
		r.electionElapsed = 0
		r.logger.Infof("%x [term %d] starts to transfer leadership to %x", r.id, r.Term, r.leadTransferee)
		if pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(leadTransferee)
			r.logger.Infof("%x sends MsgTimeoutNow to %x immediately as %x already has up-to-date log",
				r.id, leadTransferee, leadTransferee)
		} else {
			r.sendAppend(leadTransferee)
		}
		return nil
	default:
		return nil
	}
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
		myVoteRespType := pb.MsgVoteResp
		if r.state == StatePreCandidate {
			myVoteRespType = pb.MsgPreVoteResp
		}
		if m.GetType() != myVoteRespType {
			return nil
		}
		gr, rj, res := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		r.logger.Infof("%x has received %d %s votes and %d vote rejections", r.id, gr, m.GetType(), rj)
		switch res {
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
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping leader transfer msg", r.id, r.Term)
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgTimeoutNow:
		r.logger.Infof("%x [term %d] received MsgTimeoutNow from %x and starts an election to get leadership.", r.id, r.Term, m.GetFrom())
		r.hup(campaignTransfer)
	case pb.MsgReadIndex:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping index reading msg", r.id, r.Term)
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgReadIndexResp:
		if len(m.GetEntries()) != 1 {
			r.logger.Errorf("%x invalid format of MsgReadIndexResp from %x, entries count: %d", r.id, m.GetFrom(), len(m.GetEntries()))
			return nil
		}
		r.readStates = append(r.readStates, ReadState{
			Index:      m.GetIndex(),
			RequestCtx: m.GetEntries()[0].Data,
		})
	case pb.MsgForgetLeader:
		if r.readOnly.option == ReadOnlyLeaseBased {
			r.logger.Errorf("ignoring MsgForgetLeader due to ReadOnlyLeaseBased")
			return nil
		}
		if r.lead != None {
			r.logger.Infof("%x forgetting leader %x at term %d", r.id, r.lead, r.Term)
			r.lead = None
		}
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
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(r.raftLog.committed),
		})
		return
	}

	a := logSliceFromMsgApp(m)
	if lastnewi, ok := r.raftLog.maybeAppend(a, m.GetCommit()); ok {
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(lastnewi),
		})
		return
	}

	hintIndex := m.GetIndex()
	if lastIndex := r.raftLog.lastIndex(); hintIndex > lastIndex {
		hintIndex = lastIndex
	}
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.GetLogTerm())
	logterm, err := r.raftLog.term(m.GetIndex())
	logterm = r.raftLog.zeroTermOnOutOfBounds(logterm, err)
	r.logger.Debugf("%x [logterm: %d, index: %d] rejected MsgApp [logterm: %d, index: %d] from %x",
		r.id, logterm, m.GetIndex(), m.GetLogTerm(), m.GetIndex(), m.GetFrom())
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
	s := pb.EnsureSnapshot(m.Snapshot)
	meta := s.GetMetadata()
	sindex, sterm := meta.GetIndex(), meta.GetTerm()
	restored := r.restore(s)
	var respIndex uint64
	if restored {
		r.logger.Infof("%x [commit: %d] restored snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, sindex, sterm)
		respIndex = r.raftLog.lastIndex()
	} else {
		r.logger.Infof("%x [commit: %d] ignored snapshot [index: %d, term: %d]", r.id, r.raftLog.committed, sindex, sterm)
		respIndex = r.raftLog.committed
	}
	r.send(&pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		To:    new(m.GetFrom()),
		Index: new(respIndex),
	})
}

func (r *raft) restore(s *pb.Snapshot) bool {
	s = pb.EnsureSnapshot(s)
	meta := s.GetMetadata()
	id := entryID{term: meta.GetTerm(), index: meta.GetIndex()}
	cs := pb.EnsureConfState(meta.GetConfState())

	if r.state != StateFollower {
		r.logger.Warningf("%x attempted to restore snapshot as leader; should never happen", r.id)
		r.becomeFollower(r.Term+1, None)
		return false
	}
	if id.index <= r.raftLog.committed {
		return false
	}
	if !confStateContains(cs, r.id) {
		r.logger.Warningf("%x attempted to restore snapshot but it is not in the ConfState %v; should never happen", r.id, cs)
		return false
	}

	last := r.raftLog.lastEntryID()
	if r.raftLog.matchTerm(id) {
		r.raftLog.commitTo(id.index)
		r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] fast-forwarded commit to snapshot [index: %d, term: %d]",
			r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
		return false
	}

	r.raftLog.restore(s)
	r.trk = tracker.MakeProgressTracker(r.trk.MaxInflight, r.trk.MaxInflightBytes)
	cfg, prs, err := confchange.Restore(confchange.Changer{
		Tracker:   r.trk,
		LastIndex: r.raftLog.lastIndex(),
	}, cs)
	if err != nil {
		panic(fmt.Sprintf("unable to restore conf state %v: %v", cs, err))
	}
	r.switchToConfig(cfg, prs)
	last = r.raftLog.lastEntryID()
	r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] restored snapshot [index: %d, term: %d]",
		r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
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
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	var (
		cfg tracker.Config
		prs tracker.ProgressMap
		err error
	)
	if cc.LeaveJoint() {
		cfg, prs, err = changer.LeaveJoint()
	} else if autoLeave, ok := cc.EnterJoint(); ok {
		cfg, prs, err = changer.EnterJoint(autoLeave, cc.Changes...)
	} else {
		cfg, prs, err = changer.Simple(cc.Changes...)
	}
	if err != nil {
		panic(err)
	}
	return r.switchToConfig(cfg, prs)
}

func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	pendingConfIndex := r.pendingConfIndex
	r.trk.Config = cfg
	r.trk.Progress = trk

	r.isLearner = false
	if pr := r.trk.Progress[r.id]; pr != nil {
		r.isLearner = pr.IsLearner
	}
	traceConfChangeEvent(cfg, r)
	r.logger.Infof("%x switched to configuration %s", r.id, r.trk.Config)
	cs := r.trk.ConfState()

	selfProgress := r.trk.Progress[r.id]
	if r.state == StateLeader && (selfProgress == nil || selfProgress.IsLearner) && r.stepDownOnRemoval {
		r.becomeFollower(r.Term, None)
		r.pendingConfIndex = pendingConfIndex
		return cs
	}

	if r.state == StateLeader {
		if r.maybeCommit() {
			releasePendingReadIndexMessages(r)
		}
		r.bcastAppend()
	}

	if r.leadTransferee != None {
		pr := r.trk.Progress[r.leadTransferee]
		if pr == nil || pr.IsLearner {
			r.abortLeaderTransfer()
		}
	}
	r.pendingConfIndex = pendingConfIndex
	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state.GetCommit() < r.raftLog.committed || state.GetCommit() > r.raftLog.lastIndex() {
		r.logger.Panicf("%x state.commit %d is out of range [%d, %d]", r.id, state.GetCommit(), r.raftLog.committed, r.raftLog.lastIndex())
	}
	r.raftLog.commitTo(state.GetCommit())
	r.Term = state.GetTerm()
	r.Vote = state.GetVote()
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
	term, err := r.raftLog.term(r.raftLog.committed)
	term = r.raftLog.zeroTermOnOutOfBounds(term, err)
	return term == r.Term
}

func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message {
	var ctx []byte
	if len(req.GetEntries()) > 0 {
		ctx = req.GetEntries()[0].Data
	}
	if req.GetFrom() == None || req.GetFrom() == r.id {
		r.readStates = append(r.readStates, ReadState{Index: readIndex, RequestCtx: ctx})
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
	if r.uncommittedSize > 0 && s > 0 && r.uncommittedSize+s > r.maxUncommittedSize {
		return false
	}
	r.uncommittedSize += s
	return true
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
		r.logger.Errorf("pending MsgReadIndex should be released only after first commit in current term")
		return
	}
	msgs := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil
	for _, m := range msgs {
		sendMsgReadIndexResponse(r, m)
	}
}

func sendMsgReadIndexResponse(r *raft, m *pb.Message) {
	if r.readOnly.option == ReadOnlySafe && !r.trk.IsSingleton() {
		r.readOnly.addRequest(r.raftLog.committed, m)
		r.readOnly.recvAck(r.id, r.readOnly.heartbeatCtx())
		r.bcastHeartbeat()
		return
	}
	resp := r.responseToReadIndexReq(m, r.raftLog.committed)
	if resp.GetTo() != None {
		r.send(resp)
	}
}

func confChangeFromEntry(ent *pb.Entry) (pb.ConfChangeI, error) {
	switch ent.GetType() {
	case pb.EntryConfChange:
		var cc pb.ConfChange
		if err := proto.Unmarshal(ent.Data, &cc); err != nil {
			return nil, err
		}
		return &cc, nil
	case pb.EntryConfChangeV2:
		var cc pb.ConfChangeV2
		if err := proto.Unmarshal(ent.Data, &cc); err != nil {
			return nil, err
		}
		return &cc, nil
	default:
		return nil, nil
	}
}

func (r *raft) confChangeCheckFailure(cc pb.ConfChangeI) string {
	ccv2 := cc.AsV2()
	alreadyPending := r.pendingConfIndex > r.raftLog.applied
	alreadyJoint := len(r.trk.Config.Voters[1]) > 0
	wantsLeaveJoint := len(ccv2.Changes) == 0
	switch {
	case alreadyPending:
		return fmt.Sprintf("possible unapplied conf change at index %d (applied to %d)", r.pendingConfIndex, r.raftLog.applied)
	case alreadyJoint && !wantsLeaveJoint:
		return "must transition out of joint config first"
	case !alreadyJoint && wantsLeaveJoint:
		return "not in joint state; refusing empty conf change"
	}

	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	var err error
	if wantsLeaveJoint {
		_, _, err = changer.LeaveJoint()
	} else if autoLeave, ok := ccv2.EnterJoint(); ok {
		_, _, err = changer.EnterJoint(autoLeave, ccv2.Changes...)
	} else {
		_, _, err = changer.Simple(ccv2.Changes...)
	}
	if err != nil {
		return err.Error()
	}
	return ""
}

func confStateContains(cs *pb.ConfState, id uint64) bool {
	for _, v := range cs.GetVoters() {
		if v == id {
			return true
		}
	}
	for _, v := range cs.GetLearners() {
		if v == id {
			return true
		}
	}
	for _, v := range cs.GetVotersOutgoing() {
		if v == id {
			return true
		}
	}
	return false
}
