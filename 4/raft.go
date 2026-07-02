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

type stepFunc func(r *raft, m *pb.Message) error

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

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("raft: cannot use none as id")
	}
	if IsLocalMsgTarget(c.ID) {
		return fmt.Errorf("raft: cannot use local target %d as id", c.ID)
	}
	if c.HeartbeatTick <= 0 {
		return errors.New("raft: heartbeat tick must be greater than zero")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("raft: election tick must be greater than heartbeat tick")
	}
	if c.Storage == nil {
		return errors.New("raft: storage must not be nil")
	}
	if c.MaxInflightMsgs <= 0 {
		return errors.New("raft: max inflight messages must be greater than zero")
	}
	if c.MaxInflightBytes != 0 && c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("raft: max inflight bytes must be greater than or equal to max message size")
	}
	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("raft: lease-based read-only option requires check quorum")
	}
	if c.Logger == nil {
		c.Logger = getLogger()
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
	r := &raft{
		id:                          c.ID,
		lead:                        None,
		leadTransferee:              None,
		raftLog:                     newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady)),
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		trk:                         tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes),
		state:                       StateFollower,
		readOnly:                    newReadOnly(c.ReadOnlyOption),
		electionTimeout:             c.ElectionTick,
		heartbeatTimeout:            c.HeartbeatTick,
		logger:                      c.Logger,
		checkQuorum:                 c.CheckQuorum,
		preVote:                     c.PreVote,
		disableProposalForwarding:   c.DisableProposalForwarding,
		disableConfChangeValidation: c.DisableConfChangeValidation,
		stepDownOnRemoval:           c.StepDownOnRemoval,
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

	if !IsEmptyHardState(hs) {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		r.raftLog.appliedTo(c.Applied, 0)
	}
	r.becomeFollower(r.Term, None)

	lastIndex := r.raftLog.lastIndex()
	lastTerm, _ := r.raftLog.term(lastIndex)
	r.logger.Infof("newRaft %x [peers: %v, term: %d, commit: %d, applied: %d, lastindex: %d, lastterm: %d]",
		r.id, r.trk.VoterNodes(), r.Term, r.raftLog.committed, r.raftLog.applied, lastIndex, lastTerm)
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

	t := m.GetType()
	switch t {
	case pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp:
		if m.GetTerm() == 0 {
			panic(fmt.Sprintf("raft: message %v requires a term", t))
		}
	case pb.MsgProp, pb.MsgReadIndex:
		m.Term = nil
	default:
		if !IsLocalMsg(t) {
			if m.GetTerm() != 0 {
				panic(fmt.Sprintf("raft: message %v has unexpected term %d", t, m.GetTerm()))
			}
			m.Term = new(r.Term)
		}
	}

	afterAppend := false
	switch t {
	case pb.MsgAppResp, pb.MsgVoteResp, pb.MsgPreVoteResp:
		afterAppend = true
	}
	if m.GetTo() == r.id && !afterAppend {
		panic(fmt.Sprintf("raft: cannot send immediate message %v to self", t))
	}
	traceSendMessage(r, m)
	if afterAppend {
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
	if pr == nil {
		return false
	}
	if pr.IsPaused() {
		return false
	}

	prev := pr.Next - 1
	term, termErr := r.raftLog.term(prev)
	if termErr != nil {
		return r.maybeSendSnapshot(to, pr)
	}

	var ents []*pb.Entry
	var entsErr error
	if pr.State != tracker.StateReplicate || !pr.Inflights.Full() {
		ents, entsErr = r.raftLog.entries(pr.Next, r.maxMsgSize)
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	if entsErr != nil {
		return r.maybeSendSnapshot(to, pr)
	}

	r.send(&pb.Message{
		Type:    pb.MsgApp.Enum(),
		To:      new(to),
		Index:   new(prev),
		LogTerm: new(term),
		Entries: ents,
		Commit:  new(r.raftLog.committed),
	})
	pr.SentEntries(len(ents), uint64(entsSize(ents)))
	pr.SentCommit(r.raftLog.committed)
	return true
}

func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if !pr.RecentActive {
		return false
	}
	snap, err := r.raftLog.snapshot()
	if errors.Is(err, ErrSnapshotTemporarilyUnavailable) {
		return false
	}
	if err != nil {
		panic(err)
	}
	if IsEmptySnap(snap) {
		panic("raft: need non-empty snapshot")
	}
	snap = pb.EnsureSnapshot(snap)
	index := snap.GetMetadata().GetIndex()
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
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	ids := make([]uint64, 0, len(r.trk.Progress))
	for id := range r.trk.Progress {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if id != r.id {
			r.sendHeartbeat(id, ctx)
		}
	}
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	r.raftLog.appliedTo(index, size)
	if r.state == StateLeader && r.trk.AutoLeave && oldApplied < r.raftLog.applied {
		m, err := confChangeToMsg(nil)
		if err != nil {
			panic(err)
		}
		m.To = new(r.id)
		if err := r.Step(m); err != nil && !errors.Is(err, ErrProposalDropped) {
			r.logger.Warningf("raft: auto-leave joint configuration proposal failed: %v", err)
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
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		pr.Inflights = tracker.NewInflights(r.trk.MaxInflight, r.trk.MaxInflightBytes)
		pr.BecomeProbe()
		pr.Match = 0
		pr.Next = last + 1
		pr.PendingSnapshot = 0
		pr.RecentActive = false
		pr.MsgAppFlowPaused = false
		if id == r.id {
			pr.Match = last
			pr.Next = last + 1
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
	ents := make([]*pb.Entry, len(es))
	last := r.raftLog.lastIndex()
	for i, e := range es {
		if e == nil {
			ents[i] = &pb.Entry{}
		} else {
			ents[i] = proto.Clone(e).(*pb.Entry)
		}
		ents[i].Term = new(r.Term)
		index := last + uint64(i) + 1
		ents[i].Index = new(index)
	}
	if !r.increaseUncommittedSize(ents) {
		return false
	}
	last = r.raftLog.append(ents...)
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
		if err := r.Step(&pb.Message{Type: pb.MsgHup.Enum(), From: new(r.id)}); err != nil {
			r.logger.Warningf("raft: election step failed: %v", err)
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
				r.logger.Warningf("raft: check quorum step failed: %v", err)
			}
		}
		if r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}

	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		if err := r.Step(&pb.Message{Type: pb.MsgBeat.Enum()}); err != nil {
			r.logger.Warningf("raft: heartbeat step failed: %v", err)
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
}

func (r *raft) becomeCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to candidate")
	}
	r.step = stepCandidate
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.Vote = r.id
	r.state = StateCandidate
	traceBecomeCandidate(r)
}

func (r *raft) becomePreCandidate() {
	if r.state == StateLeader {
		panic("raft: invalid transition from leader to pre-candidate")
	}
	r.step = stepCandidate
	r.trk.ResetVotes()
	r.tick = r.tickElection
	r.lead = None
	r.state = StatePreCandidate
	traceBecomeCandidate(r)
}

func (r *raft) becomeLeader() {
	if r.state == StateFollower {
		panic("raft: invalid transition from follower to leader")
	}
	r.step = stepLeader
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.lead = r.id
	r.state = StateLeader
	if pr := r.trk.Progress[r.id]; pr != nil {
		pr.Match = r.raftLog.lastIndex()
		pr.Next = pr.Match + 1
		pr.RecentActive = true
		pr.BecomeReplicate()
	}
	r.pendingConfIndex = r.raftLog.lastIndex()
	if !r.appendEntry(&pb.Entry{Type: pb.EntryNormal.Enum()}) {
		panic("raft: leader failed to append noop entry")
	}
	traceBecomeLeader(r)
}

func (r *raft) hup(t CampaignType) {
	if r.state == StateLeader {
		return
	}
	if !r.promotable() {
		r.logger.Warningf("raft: %x is unpromotable and cannot campaign", r.id)
		return
	}
	if r.hasUnappliedConfChanges() {
		r.logger.Warningf("raft: %x cannot campaign while configuration changes are unapplied", r.id)
		return
	}
	r.campaign(t)
}

func (r *raft) hasUnappliedConfChanges() bool {
	if r.raftLog.applied >= r.raftLog.committed {
		return false
	}
	found := false
	err := r.raftLog.scan(r.raftLog.applied+1, r.raftLog.committed+1, entryEncodingSize(noLimit), func(ents []*pb.Entry) error {
		for _, e := range ents {
			switch e.GetType() {
			case pb.EntryConfChange, pb.EntryConfChangeV2:
				found = true
				return errBreak
			}
		}
		return nil
	})
	if errors.Is(err, errBreak) {
		return true
	}
	if err != nil {
		panic(err)
	}
	return found
}

func (r *raft) campaign(t CampaignType) {
	var voteMsg pb.MessageType
	var term uint64
	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = pb.MsgPreVote
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = pb.MsgVote
		term = r.Term
	}

	respType := voteRespMsgType(voteMsg)
	r.send(&pb.Message{
		Type: respType.Enum(),
		To:   new(r.id),
		Term: new(term),
	})

	last := r.raftLog.lastEntryID()
	ids := r.trk.VoterNodes()
	slices.Sort(ids)
	for _, id := range ids {
		if id == r.id {
			continue
		}
		msg := &pb.Message{
			Type:    voteMsg.Enum(),
			To:      new(id),
			Term:    new(term),
			Index:   new(last.index),
			LogTerm: new(last.term),
		}
		if t == campaignTransfer {
			msg.Context = []byte(campaignTransfer)
		}
		r.send(msg)
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	r.trk.RecordVote(id, v)
	return r.trk.TallyVotes()
}

func (r *raft) Step(m *pb.Message) error {
	if m == nil {
		return errors.New("raft: nil message")
	}
	traceReceiveMessage(r, m)
	t := m.GetType()

	if m.GetTerm() != 0 {
		if m.GetTerm() > r.Term {
			switch t {
			case pb.MsgVote, pb.MsgPreVote:
				force := bytes.Equal(m.GetContext(), []byte(campaignTransfer))
				inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
				if !force && inLease {
					return nil
				}
				if t == pb.MsgVote {
					r.becomeFollower(m.GetTerm(), None)
				}
			case pb.MsgPreVoteResp:
				if m.GetReject() {
					r.becomeFollower(m.GetTerm(), None)
				}
			case pb.MsgApp, pb.MsgHeartbeat, pb.MsgSnap:
				r.becomeFollower(m.GetTerm(), m.GetFrom())
			default:
				r.becomeFollower(m.GetTerm(), None)
			}
		} else if m.GetTerm() < r.Term {
			switch t {
			case pb.MsgStorageAppendResp:
				if m.GetSnapshot() != nil {
					r.appliedSnap(m.GetSnapshot())
				}
			case pb.MsgApp, pb.MsgHeartbeat:
				if r.checkQuorum || r.preVote {
					reject := true
					r.send(&pb.Message{
						Type:   pb.MsgAppResp.Enum(),
						To:     new(m.GetFrom()),
						Reject: new(reject),
					})
				}
			case pb.MsgPreVote:
				reject := true
				r.send(&pb.Message{
					Type:   pb.MsgPreVoteResp.Enum(),
					To:     new(m.GetFrom()),
					Term:   new(r.Term),
					Reject: new(reject),
				})
			}
			return nil
		}
	}

	switch t {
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
		if m.GetSnapshot() != nil {
			r.appliedSnap(m.GetSnapshot())
		}
		return nil
	case pb.MsgStorageApplyResp:
		ents := m.GetEntries()
		if len(ents) > 0 {
			last := ents[len(ents)-1].GetIndex()
			size := entsSize(ents)
			r.appliedTo(last, size)
			r.reduceUncommittedSize(payloadsSize(ents))
		}
		return nil
	case pb.MsgVote, pb.MsgPreVote:
		canVote := r.Vote == m.GetFrom() ||
			(r.Vote == None && r.lead == None) ||
			(t == pb.MsgPreVote && m.GetTerm() > r.Term)
		grant := canVote && r.raftLog.isUpToDate(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
		if grant {
			r.send(&pb.Message{
				Type: voteRespMsgType(t).Enum(),
				To:   new(m.GetFrom()),
				Term: new(m.GetTerm()),
			})
			if t == pb.MsgVote {
				r.electionElapsed = 0
				r.Vote = m.GetFrom()
			}
		} else {
			r.send(&pb.Message{
				Type:   voteRespMsgType(t).Enum(),
				To:     new(m.GetFrom()),
				Term:   new(r.Term),
				Reject: new(true),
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
	case pb.MsgCheckQuorum:
		if !r.trk.QuorumActive() {
			r.becomeFollower(r.Term, None)
			return nil
		}
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if id != r.id {
				pr.RecentActive = false
			}
		})
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			panic("raft: empty proposal")
		}
		if r.trk.Progress[r.id] == nil || r.leadTransferee != None {
			return ErrProposalDropped
		}
		ents := make([]*pb.Entry, len(m.GetEntries()))
		pendingConfIndex := r.pendingConfIndex
		var tracedConfChanges []pb.ConfChangeI
		for i, e := range m.GetEntries() {
			ents[i] = proto.Clone(e).(*pb.Entry)
			var cc pb.ConfChangeI
			switch ents[i].GetType() {
			case pb.EntryConfChange:
				c := &pb.ConfChange{}
				if err := proto.Unmarshal(ents[i].Data, c); err != nil {
					return err
				}
				cc = c
			case pb.EntryConfChangeV2:
				c := &pb.ConfChangeV2{}
				if err := proto.Unmarshal(ents[i].Data, c); err != nil {
					return err
				}
				cc = c
			}
			if cc == nil {
				continue
			}
			if !r.disableConfChangeValidation {
				if pendingConfIndex != 0 {
					ents[i].Type = pb.EntryNormal.Enum()
					ents[i].Data = nil
					continue
				}
				if err := r.checkConfChange(cc); err != nil {
					ents[i].Type = pb.EntryNormal.Enum()
					ents[i].Data = nil
					continue
				}
			}
			pendingConfIndex = r.raftLog.lastIndex() + uint64(i) + 1
			tracedConfChanges = append(tracedConfChanges, cc)
		}
		if !r.appendEntry(ents...) {
			return ErrProposalDropped
		}
		r.pendingConfIndex = pendingConfIndex
		for _, cc := range tracedConfChanges {
			traceChangeConfEvent(cc, r)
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
			if m.GetLogTerm() > 0 {
				hint, _ = r.raftLog.findConflictByTerm(hint, m.GetLogTerm())
			}
			if pr.MaybeDecrTo(m.GetIndex(), hint) {
				pr.BecomeProbe()
				r.sendAppend(m.GetFrom())
			}
			return nil
		}
		pr.Inflights.FreeLE(m.GetIndex())
		if pr.MaybeUpdate(m.GetIndex()) && pr.State != tracker.StateReplicate {
			pr.BecomeReplicate()
		}
		if r.maybeCommit() {
			releasePendingReadIndexMessages(r)
			r.bcastAppend()
		}
		if r.id != m.GetFrom() {
			for r.maybeSendAppend(m.GetFrom(), false) {
			}
		}
		if r.leadTransferee == m.GetFrom() && pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(m.GetFrom())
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
		}
		if r.readOnly.option != ReadOnlySafe || len(m.GetContext()) == 0 {
			return nil
		}
		r.readOnly.recvAck(m.GetFrom(), m.GetContext())
		for _, rs := range r.readOnly.maybeAdvance(r.trk.Voters) {
			resp := r.responseToReadIndexReq(rs.req, rs.index)
			if resp.GetTo() != None {
				r.send(resp)
			}
		}
	case pb.MsgUnreachable:
		pr := r.trk.Progress[m.GetFrom()]
		if pr != nil && pr.State == tracker.StateReplicate {
			pr.BecomeProbe()
		}
	case pb.MsgSnapStatus:
		pr := r.trk.Progress[m.GetFrom()]
		if pr != nil {
			pr.BecomeProbe()
			if m.GetReject() {
				pr.PendingSnapshot = 0
			}
			r.sendAppend(m.GetFrom())
		}
	case pb.MsgTransferLeader:
		to := m.GetFrom()
		pr := r.trk.Progress[to]
		if pr == nil || pr.IsLearner || to == r.id {
			return nil
		}
		if r.leadTransferee != None && r.leadTransferee != to {
			r.abortLeaderTransfer()
		}
		r.leadTransferee = to
		r.electionElapsed = 0
		if pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(to)
		} else {
			r.sendAppend(to)
		}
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
	case pb.MsgVoteResp:
		if r.state != StateCandidate {
			return nil
		}
		_, _, res := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		switch res {
		case quorum.VoteWon:
			r.becomeLeader()
			r.bcastAppend()
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgPreVoteResp:
		if r.state != StatePreCandidate {
			return nil
		}
		_, _, res := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		switch res {
		case quorum.VoteWon:
			r.campaign(campaignElection)
		case quorum.VoteLost:
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgTimeoutNow:
	}
	return nil
}

func stepFollower(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if r.disableProposalForwarding || r.lead == None {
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
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgTimeoutNow:
		r.hup(campaignTransfer)
	case pb.MsgReadIndex:
		if r.lead == None {
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgReadIndexResp:
		if len(m.GetEntries()) != 1 {
			return nil
		}
		r.readStates = append(r.readStates, ReadState{
			Index:      m.GetIndex(),
			RequestCtx: m.GetEntries()[0].Data,
		})
	case pb.MsgForgetLeader:
		if r.readOnly.option != ReadOnlyLeaseBased {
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
	last, ok := r.raftLog.maybeAppend(logSliceFromMsgApp(m), m.GetCommit())
	if ok {
		r.send(&pb.Message{
			Type:  pb.MsgAppResp.Enum(),
			To:    new(m.GetFrom()),
			Index: new(last),
		})
		return
	}
	hintIndex := m.GetIndex()
	lastIndex := r.raftLog.lastIndex()
	if hintIndex > lastIndex {
		hintIndex = lastIndex
	}
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.GetLogTerm())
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
	r.raftLog.commitTo(m.GetCommit())
	r.send(&pb.Message{
		Type:    pb.MsgHeartbeatResp.Enum(),
		To:      new(m.GetFrom()),
		Context: m.GetContext(),
	})
}

func (r *raft) handleSnapshot(m *pb.Message) {
	snap := pb.EnsureSnapshot(m.GetSnapshot())
	r.restore(snap)
	r.send(&pb.Message{
		Type:  pb.MsgAppResp.Enum(),
		To:    new(m.GetFrom()),
		Index: new(r.raftLog.committed),
	})
}

func (r *raft) restore(s *pb.Snapshot) bool {
	s = pb.EnsureSnapshot(s)
	meta := s.GetMetadata()
	index := meta.GetIndex()
	term := meta.GetTerm()
	if index <= r.raftLog.committed {
		return false
	}
	if r.state != StateFollower {
		r.becomeFollower(r.Term, None)
		return false
	}
	cs := pb.EnsureConfState(meta.GetConfState())
	if !slices.Contains(cs.GetVoters(), r.id) &&
		!slices.Contains(cs.GetLearners(), r.id) &&
		!slices.Contains(cs.GetVotersOutgoing(), r.id) {
		return false
	}
	if r.raftLog.matchTerm(entryID{term: term, index: index}) {
		r.raftLog.commitTo(index)
		return false
	}
	r.raftLog.restore(s)
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	cfg, prs, err := confchange.Restore(changer, cs)
	if err != nil {
		panic(err)
	}
	r.switchToConfig(cfg, prs)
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
	var cfg tracker.Config
	var prs tracker.ProgressMap
	var err error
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
	traceChangeConfEvent(cc, r)
	return r.switchToConfig(cfg, prs)
}

func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	r.trk.Config = cfg
	r.trk.Progress = trk
	if pr := r.trk.Progress[r.id]; pr != nil {
		r.isLearner = pr.IsLearner
	} else {
		r.isLearner = false
	}
	r.pendingConfIndex = 0
	cs := r.trk.ConfState()
	traceConfChangeEvent(cfg, r)

	if r.state == StateLeader {
		if pr := r.trk.Progress[r.id]; pr == nil || pr.IsLearner {
			if r.stepDownOnRemoval {
				r.becomeFollower(r.Term, None)
			}
		}
		if r.state == StateLeader {
			if pr := r.trk.Progress[r.id]; pr != nil {
				pr.Match = r.raftLog.lastIndex()
				pr.Next = pr.Match + 1
			}
			if r.maybeCommit() {
				releasePendingReadIndexMessages(r)
				r.bcastAppend()
			} else {
				ids := make([]uint64, 0, len(r.trk.Progress))
				for id := range r.trk.Progress {
					ids = append(ids, id)
				}
				slices.Sort(ids)
				for _, id := range ids {
					if id != r.id {
						r.maybeSendAppend(id, false)
					}
				}
			}
		}
	}
	if r.leadTransferee != None && !slices.Contains(r.trk.VoterNodes(), r.leadTransferee) {
		r.abortLeaderTransfer()
	}
	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state == nil {
		return
	}
	commit := state.GetCommit()
	if commit > r.raftLog.lastIndex() {
		panic(fmt.Sprintf("raft: hardstate commit %d is out of range [0, %d]", commit, r.raftLog.lastIndex()))
	}
	r.raftLog.commitTo(commit)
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
	if len(req.GetEntries()) > 0 && req.GetEntries()[0] != nil {
		ctx = req.GetEntries()[0].Data
	} else {
		ctx = req.GetContext()
	}
	if req.GetFrom() == None || req.GetFrom() == r.id || IsLocalMsgTarget(req.GetFrom()) {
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
	if r.uncommittedSize > 0 && s > 0 {
		if s > r.maxUncommittedSize || r.uncommittedSize > r.maxUncommittedSize-s {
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

func (r *raft) checkConfChange(cc pb.ConfChangeI) error {
	c := cc.AsV2()
	changer := confchange.Changer{Tracker: r.trk, LastIndex: r.raftLog.lastIndex()}
	if c.LeaveJoint() {
		_, _, err := changer.LeaveJoint()
		return err
	}
	if autoLeave, ok := c.EnterJoint(); ok {
		_, _, err := changer.EnterJoint(autoLeave, c.Changes...)
		return err
	}
	_, _, err := changer.Simple(c.Changes...)
	return err
}
