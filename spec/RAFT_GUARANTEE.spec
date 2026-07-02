TARGET
======

Generate exactly one file: raft.go (package raft).

It must be a drop-in replacement for the etcd raft module's core state
machine. Use only the infrastructure described in RELY; do not generate
or modify any other source files.

Algorithm authority (read in this order):
1. GUARANTEE (this file) — exact wire behavior, function contracts, and
   interaction-test-visible semantics. When GUARANTEE and etcdraft.tla disagree
   on message fields or call order, GUARANTEE wins.
2. RELY — types, helper APIs, and reusable subpackages.
3. RAFT_LOG — exact log strings required by datadriven interaction tests.
4. RAFT_SPECIFICATION — TLA-to-Go mapping and safety intuition.
5. etcdraft.tla — election/log-matching safety properties only; NOT a literal
   recipe for every RPC field (see Replication and commit behavior below).

GUARANTEE
=========

The generated `raft.go` must define the constants, types, fields, functions,
and behavior below.

Required package-level definitions.

    const None uint64 = 0
        No node or no known leader.

    const LocalAppendThread uint64 = math.MaxUint64
        Local async append pseudo target; not a raft peer.

    const LocalApplyThread uint64 = math.MaxUint64 - 1
        Local async apply pseudo target; not a raft peer.

    const noLimit = math.MaxUint64
        Untyped unlimited-size sentinel; initializer is exactly `math.MaxUint64`.

    var ErrProposalDropped = errors.New("raft proposal dropped")
        Proposal refusal error; string is exactly "raft proposal dropped".

    var errBreak = errors.New("break")
        Package-level scan-break sentinel; string is exactly "break".

    type lockedRand struct { mu sync.Mutex }
        Synchronized random helper; `mu` is a named field, not embedded.

    func (r *lockedRand) Intn(n int) int
        { Pre: r != nil && n > 0 }
        v := r.Intn(n)
        { Post: 0 <= v < n; r.mu was locked and unlocked manually around
                rand.Int(rand.Reader, big.NewInt(int64(n))). }
        { Forbidden: using defer for unlock, adding extra n <= 0 guards, or
                     handling the rand.Int error with any outcome other than
                     panic(err). }

    var globalRand = &lockedRand{}
        Shared helper; use this composite literal.

    type CampaignType string
        Campaign reason.

    const (
        campaignPreElection CampaignType = "CampaignPreElection"
            PreVote campaign.

        campaignElection    CampaignType = "CampaignElection"
            Real election.

        campaignTransfer    CampaignType = "CampaignTransfer"
            Transfer election; bypasses PreVote.
    )

    type StateType uint64
        Local role.

    const (
        StateFollower StateType = iota
            Follower.

        StateCandidate
            Real candidate.

        StateLeader
            Leader.

        StatePreCandidate
            PreVote candidate.

        numStates
            State count.
    )

    var stmap = [...]string{
        "StateFollower", "StateCandidate", "StateLeader", "StatePreCandidate",
    }
        Package-level StateType string table.

    func (st StateType) String() string
        { Pre: 0 <= st < numStates }
        s := st.String()
        { Post: s == stmap[st] and every returned string keeps the "State"
                prefix. }

    type ReadOnlyOption int
        ReadIndex mode.

    const (
        ReadOnlySafe ReadOnlyOption = iota
            Heartbeat-quorum ReadIndex.

        ReadOnlyLeaseBased
            Leader-lease ReadIndex; requires CheckQuorum.
    )

`Config` must include exactly these public fields:

    ID uint64
        Local node ID; non-zero and not a local pseudo target.

    ElectionTick int
        Election timeout base; must be greater than HeartbeatTick.

    HeartbeatTick int
        Leader heartbeat interval; must be positive.

    Storage Storage
        Persistent log/state storage; must be non-nil.

    Applied uint64
        Restart applied index.

    AsyncStorageWrites bool
        Enables local storage messages and their responses.

    MaxSizePerMsg uint64
        MsgApp entry byte limit; zero means one entry, noLimit means unlimited.

    MaxCommittedSizePerReady uint64
        Ready committed-entry byte limit; defaults to MaxSizePerMsg.

    MaxUncommittedEntriesSize uint64
        Leader proposal backpressure limit; zero defaults to noLimit.

    MaxInflightMsgs int
        Per-peer inflight append count; must be positive.

    MaxInflightBytes uint64
        Per-peer inflight byte limit; zero defaults to noLimit.

    CheckQuorum bool
        Enables quorum activity checks and leader-lease vote suppression.

    PreVote bool
        Enables pre-election probing.

    ReadOnlyOption ReadOnlyOption
        ReadIndex mode; ReadOnlyLeaseBased requires CheckQuorum.

    Logger Logger
        Diagnostics logger; defaults to getLogger().

    DisableProposalForwarding bool
        If true, followers drop instead of forward proposals.

    DisableConfChangeValidation bool
        If true, relax leader proposal-time config-change validation.

    StepDownOnRemoval bool
        If true, removed/demoted leaders step down.

    TraceLogger TraceLogger
        Optional trace sink.

`Config.validate()` must have the signature `func (c *Config) validate() error`.

    { Pre: c != nil }
    err := c.validate()
    { Post: err == nil => all Config validity predicates and defaulting
            predicates from the required function contract hold. }
    { Error: err != nil for invalid ID, local pseudo-node ID, non-positive
             HeartbeatTick, ElectionTick <= HeartbeatTick, nil Storage,
             non-positive MaxInflightMsgs, non-zero MaxInflightBytes <
             MaxSizePerMsg, or ReadOnlyLeaseBased without CheckQuorum. }
    { Caller obligation: newRaft panics on err != nil. }

`raft` must contain exactly these fields and no others:

    id uint64
        Local node ID.

    Term uint64
        Current term; persisted through HardState.

    Vote uint64
        Voted node in current term; None means no vote.

    readStates []ReadState
        Ready-visible ReadIndex results.

    raftLog *raftLog
        Log, snapshot, commit, and apply state.

    maxMsgSize entryEncodingSize
        MsgApp size limit.

    maxUncommittedSize entryPayloadSize
        Proposal backpressure limit.

    trk tracker.ProgressTracker
        Membership, votes, progress, quorum, and commit tracker.

    state StateType
        Current role.

    isLearner bool
        Local learner flag.

    msgs []*pb.Message
        Immediate outbound messages.

    msgsAfterAppend []*pb.Message
        Outbound messages gated on local persistence.

    lead uint64
        Known leader, or None.

    leadTransferee uint64
        Leader transfer target, or None.

    pendingConfIndex uint64
        Highest unapplied proposed config-change index; zero means none.

    disableConfChangeValidation bool
        Cached Config.DisableConfChangeValidation.

    uncommittedSize entryPayloadSize
        Leader uncommitted proposal bytes.

    readOnly *readOnly
        ReadIndex helper.

    electionElapsed int
        Election timer counter.

    heartbeatElapsed int
        Heartbeat timer counter.

    checkQuorum bool
        Cached Config.CheckQuorum.

    preVote bool
        Cached Config.PreVote.

    heartbeatTimeout int
        Configured heartbeat tick interval.

    electionTimeout int
        Configured base election timeout.

    randomizedElectionTimeout int
        Election timeout with jitter.

    disableProposalForwarding bool
        Cached Config.DisableProposalForwarding.

    stepDownOnRemoval bool
        Cached Config.StepDownOnRemoval.

    tick func()
        Role-specific timer function.

    step stepFunc
        Role-specific message handler.

    logger Logger
        Logger used by raft state machine.

    pendingReadIndexMessages []*pb.Message
        ReadIndex requests delayed until current-term commit.

    traceLogger TraceLogger
        Optional trace sink.

`tick` is a field, not a method. Do not generate `func (r *raft) tick()`.

Required function signatures.

The generated file must define these signatures exactly. Detailed behavior is
specified in the Hoare blocks below this list.

    type stepFunc func(r *raft, m *pb.Message) error
        { Invariant: r.step in {stepFollower, stepCandidate, stepLeader}. }

    func (c *Config) validate() error
        { Post: fills defaults and rejects invalid Config as specified above. }

    func newRaft(c *Config) *raft
        { Post: builds raft from Config + Storage InitialState; starts follower. }

    func (r *raft) hasLeader() bool
        { Post: ret == (r.lead != None). }

    func (r *raft) softState() SoftState
        { Post: ret == SoftState{Lead:r.lead, RaftState:r.state}. }

    func (r *raft) hardState() *pb.HardState
        { Post: ret == HardState{Term:r.Term, Vote:r.Vote, Commit:r.raftLog.committed}. }

    func (r *raft) send(m *pb.Message)
        { Post: sets From/Term, routes durability responses to msgsAfterAppend,
                routes other messages to msgs; panics on invalid terms/self-send. }

    func (r *raft) sendAppend(to uint64)
        { Post: same as maybeSendAppend(to, true). }

    func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool
        { Pre: pr := r.trk.Progress[to] is non-nil when called from replication
                paths that already checked membership. }
        { Post: if pr.IsPaused() then ret == false; else if prev-term lookup
                fails then ret == maybeSendSnapshot(to, pr); else if
                pr.State == StateReplicate && pr.Inflights.Full() then ents
                MUST remain empty (MAY still send an empty MsgApp when sendIfEmpty);
                otherwise ents are loaded from raftLog.entries(pr.Next,...);
                if len(ents)==0 && !sendIfEmpty then ret == false; else sends
                MsgApp with prev index/term, updates SentEntries and SentCommit;
                ret == true. }
        { Mandatory — MsgApp.Commit on send: MUST set Commit to
                r.raftLog.committed exactly; MUST NOT cap Commit to
                prevIndex+len(ents) or to pr.Match on the leader send path.
                The follower applies min(Commit, lastnewi) inside
                raftLog.maybeAppend; leader-side capping is forbidden even though
                etcdraft.tla models a smaller leader commit for verification
                simplicity. Empty MsgApp while inflights are saturated MUST still
                carry the full leader committed index (required by flow-control
                interaction tests). }
        { Mandatory — after sending: pr.SentCommit(r.raftLog.committed) with the
                same value as MsgApp.Commit. }
        { MUST NOT: load entries while StateReplicate && Inflights.Full()
                     (causes Inflights.Add panic or replication stall). }
        { MUST NOT: cap MsgApp.Commit to prevIndex+len(ents). }

    func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool
        { Post: returns false when inactive or snapshot temporarily unavailable;
                otherwise BecomeSnapshot and send MsgSnap; panic on fatal snapshot errors. }

    func (r *raft) sendHeartbeat(to uint64, ctx []byte)
        { Post: sends MsgHeartbeat with Commit=min(pr.Match, committed), then SentCommit. }

    func (r *raft) bcastAppend()
        { Post: attempts sendAppend to every tracked peer except self. }

    func (r *raft) bcastHeartbeat()
        { Post: same as bcastHeartbeatWithCtx(readOnly.heartbeatCtx()). }

    func (r *raft) bcastHeartbeatWithCtx(ctx []byte)
        { Post: sends heartbeat to every tracked peer except self. }

    func (r *raft) appliedTo(index uint64, size entryEncodingSize)
        { Post: newApplied := max(index, old(applied)); raftLog.appliedTo(newApplied, size). }
        { Mandatory — call order (execute exactly):
                1. oldApplied := r.raftLog.applied
                2. newApplied := max(index, oldApplied)
                3. r.raftLog.appliedTo(newApplied, size)
                4. IF r.state == StateLeader
                   AND r.trk.Config.AutoLeave
                   AND newApplied >= r.pendingConfIndex:
                       m, err := confChangeToMsg(nil)
                       IF err != nil: panic(err)
                       IF r.Step(m) != nil:
                           Debugf not-initiating-autoleave (r.trk.Config, err)
                       ELSE:
                           Infof initiating-autoleave (r.trk.Config)
                Trigger uses newApplied >= pendingConfIndex (repeatable each apply).
                MUST NOT use oldApplied < pendingConfIndex <= index — that misses
                re-tries after a failed Step and fails TestRawNodeJointAutoLeave. }

    func (r *raft) appliedSnap(snap *pb.Snapshot)
        { Post: stableSnapTo(snap.Metadata.Index), then appliedTo(index, 0). }

    func (r *raft) maybeCommit() bool
        { Post: ret == raftLog.maybeCommit(entryID{term:r.Term,index:r.trk.Committed()});
                traceCommit is deferred. }

    func (r *raft) reset(term uint64)
        { Post: resets term/vote if needed, leader/timers/transfer/votes/progress,
                pendingConfIndex, uncommittedSize, and readOnly; does not set state. }
        { Mandatory: MUST assign `pr.Inflights = tracker.NewInflights(...)` before
                ANY call that resets Progress state (BecomeProbe, ResetState, or
                equivalent); for each peer, self id MUST get Match=lastIndex,
                Next=lastIndex+1, RecentActive=true; other peers MUST get
                Match=0, Next=lastIndex+1. }
        { MUST NOT: call pr.BecomeProbe() (or any Progress method that invokes
                   Inflights.reset) while pr.Inflights is nil. }

    func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool)
        { Post: clones, terms, indexes, quota-checks, appends, traces, and self-acks entries. }

    func (r *raft) tickElection()
        { Post: increments electionElapsed; on timeout steps MsgHup through Step. }

    func (r *raft) tickHeartbeat()
        { Post: increments heartbeatElapsed and electionElapsed; on election
                timeout MAY Step(MsgCheckQuorum) when checkQuorum and MAY abort
                leader transfer when state==StateLeader && leadTransferee!=None;
                MUST Step(MsgBeat) only when state==StateLeader &&
                heartbeatElapsed>=heartbeatTimeout. }

    func (r *raft) becomeFollower(term uint64, lead uint64)
        { Post: install role-specific step/tick/state per State-transition behavior;
                SHOULD logger.Infof became-follower (required by interaction tests). }
    func (r *raft) becomeCandidate()
        { Pre: r.state != StateLeader }
        { Panic: r.state == StateLeader → panic("invalid transition [leader -> candidate]") }
        { Post: install role-specific step/tick/state per State-transition behavior. }

    func (r *raft) becomePreCandidate()
        { Pre: r.state != StateLeader }
        { Panic: r.state == StateLeader → panic("invalid transition [leader -> pre-candidate]") }
        { Post: step=stepCandidate, tick=tickElection, lead=None,
                state=StatePreCandidate; MUST call trk.ResetVotes() only; Term
                and Vote MUST remain unchanged; Frame: progress Match/Next/
                Inflights and readOnly queue MUST remain unchanged. }
        { MUST NOT: call reset() or otherwise clear replication progress. }

    func (r *raft) becomeLeader()
        { Pre: r.state != StateFollower }
        { Panic: r.state == StateFollower → panic("invalid transition [follower -> leader]") }
        { Post: install role-specific step/tick/state per State-transition behavior;
                MUST append leader noop via appendEntry(&pb.Entry{Data: nil}) only;
                MUST NOT set Entry.Type on the noop (leave nil, not EntryNormal). }
        { Mandatory — call order (execute exactly in this sequence):
                1. r.step = stepLeader
                2. r.reset(r.Term)          // resets all peers to probe; self Match=lastIndex
                3. r.tick = r.tickHeartbeat; r.lead = r.id; r.state = StateLeader
                4. pr := r.trk.Progress[r.id]; pr.BecomeReplicate(); pr.RecentActive = true
                5. r.pendingConfIndex = r.raftLog.lastIndex()
                6. traceBecomeLeader(r); appendEntry(&pb.Entry{Data: nil}) or panic
                Step 4 MUST occur after reset and BEFORE pendingConfIndex/appendEntry.
                BecomeReplicate MUST NOT be skipped because reset() already set probe
                fields — leader self MUST end in StateReplicate. }

    func (r *raft) hup(t CampaignType)
        { Post: campaigns only when leader=false, promotable=true, no unapplied conf change. }

    func (r *raft) hasUnappliedConfChanges() bool
        { Post: scans committed unapplied entries with errBreak; ret iff conf entry found. }

    func (r *raft) campaign(t CampaignType)
        { Post: PreVote uses StatePreCandidate/Term+1; real vote increments term;
                self vote is durability-ordered; peers get vote requests. }

    func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult)
        { Post: RecordVote(id,v), then return TallyVotes(). }

    func (r *raft) Step(m *pb.Message) error
        { Post: handles nil, term transitions, local/storage/vote cases, then r.step. }

    func stepLeader(r *raft, m *pb.Message) error
    func stepCandidate(r *raft, m *pb.Message) error
    func stepFollower(r *raft, m *pb.Message) error
        { Post: role-specific handlers; must be package-level funcs matching stepFunc. }

    func logSliceFromMsgApp(m *pb.Message) logSlice
        { Post: ret == logSlice{term:m.Term, prev:(m.LogTerm,m.Index), entries:m.Entries}. }

    func (r *raft) handleAppendEntries(m *pb.Message)
        { Post: if m.Index < committed, send non-reject MsgAppResp at committed and
                return; else maybeAppend via logSliceFromMsgApp or reject. }
        { Mandatory — call order (execute exactly):
                1. IF m.Index < r.raftLog.committed:
                       send MsgAppResp{To:m.From, Index:r.raftLog.committed}; RETURN
                2. a := logSliceFromMsgApp(m)
                3. IF lastnewi, ok := r.raftLog.maybeAppend(a, m.Commit); ok:
                       send MsgAppResp{To:m.From, Index:lastnewi}; RETURN
                4. // reject path
                   hintIndex := min(m.Index, r.raftLog.lastIndex())
                   hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.LogTerm)
                   logterm := r.raftLog.zeroTermOnOutOfBounds(r.raftLog.term(m.Index))
                   Debugf rejected MsgApp [logterm:logterm, index:m.Index, ...]
                   send MsgAppResp{To:m.From, Index:m.Index, Reject:true,
                       RejectHint:hintIndex, LogTerm:hintTerm}; RETURN
                Step 4 MUST use min() before findConflictByTerm. Using m.Index alone
                when lastIndex < m.Index yields wrong RejectHint/LogTerm. }

    func (r *raft) handleHeartbeat(m *pb.Message)
        { Post: commitTo(m.Commit), then MsgHeartbeatResp with Context. }

    func (r *raft) handleSnapshot(m *pb.Message)
        { Post: EnsureSnapshot, call restore(s); send MsgAppResp; returns no error. }
        { Mandatory — call order (execute exactly):
                1. s := pb.EnsureSnapshot(m.Snapshot)
                2. sindex, sterm := metadata index/term from s
                3. restored := r.restore(s)
                4. IF restored:
                       Infof restored snapshot [commit, sindex, sterm]
                       respIndex := r.raftLog.lastIndex()
                   ELSE:
                       Infof ignored snapshot [commit, sindex, sterm]
                       respIndex := r.raftLog.committed
                5. send MsgAppResp{To:m.From, Index:respIndex}; RETURN
                MUST NOT use committed for respIndex when restored==true.
                MUST NOT use lastIndex for respIndex when restored==false. }

    func (r *raft) restore(s *pb.Snapshot) bool
        { Post: rejects stale/invalid/non-follower snapshots; otherwise restores log/config. }
        { Post: if r.state != StateFollower, MUST becomeFollower(r.Term+1, None)
                and return false (defense-in-depth; normal path is follower-only). }
        { Mandatory — call order (execute exactly; return false on any early exit):
                1. s = EnsureSnapshot(s); index, term, cs from metadata
                2. IF r.state != StateFollower: Warningf; becomeFollower(Term+1,None); return false
                3. IF index <= r.raftLog.committed: return false
                4. IF r.id not in cs.Voters ∪ cs.Learners ∪ cs.VotersOutgoing: Warningf; return false
                5. last := r.raftLog.lastEntryID()
                6. IF r.raftLog.matchTerm(entryID{term,index}):
                       r.raftLog.commitTo(index);
                       Infof fast-forwarded [commit, last.index, last.term, id.index, id.term];
                       return false
                7. r.raftLog.restore(s)                    // log first, tracker second
                8. r.trk = tracker.MakeProgressTracker(r.trk.MaxInflight,
                       r.trk.MaxInflightBytes)
                9. cfg, prs, err := confchange.Restore(Changer{Tracker:r.trk,
                       LastIndex:r.raftLog.lastIndex()}, cs)
               10. IF err != nil: panic with conf state
               11. r.switchToConfig(cfg, prs)
               12. last := r.raftLog.lastEntryID()
               13. Infof restored snapshot [commit, last.index, last.term, id.index, id.term];
                   return true
                Steps 7–9 order is mandatory. Restoring into the old tracker without
                step 8 leaves stale Match/Next/Inflights and breaks snapshot tests.
                Step 12 MUST run AFTER steps 7 and 11; using pre-restore lastEntryID
                in step 13 breaks confchange_v* and snapshot_succeed_* interaction tests. }

    func (r *raft) promotable() bool
        { Post: ret == self progress exists && !learner && !hasNextOrInProgressSnapshot(). }

    func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState
        { Post: Changer Simple/EnterJoint/LeaveJoint, then switchToConfig. }

    func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState
        { Post: installs config/progress; updates learner, stepdown/probe/commit/transfer. }
        { Mandatory — call order (execute exactly):
                1. Save pendingConfIndex locally (MUST NOT assign r.pendingConfIndex=0)
                2. r.trk.Config = cfg; r.trk.Progress = trk
                3. Update r.isLearner from self progress
                4. traceConfChangeEvent(cfg, r)
                5. Infof switched-to-configuration
                6. IF r.state==StateLeader && (self removed or demoted) &&
                   r.stepDownOnRemoval: becomeFollower(r.Term, None); restore
                   pendingConfIndex; return ConfState
                7. IF r.state==StateLeader: maybeCommit/bcastAppend/probe peers
                8. Abort leader transfer when transferee invalid
                9. return ConfState
                Steps 5–6 order is mandatory: switched-to-configuration MUST log
                BEFORE becomeFollower on leader removal (confchange_v1_remove_leader_stepdown). }

    func (r *raft) loadState(state *pb.HardState)
        { Post: loads Commit/Term/Vote; panics if Commit out of range. }

    func (r *raft) pastElectionTimeout() bool
        { Post: ret == (electionElapsed >= randomizedElectionTimeout). }

    func (r *raft) resetRandomizedElectionTimeout()
        { Post: randomizedElectionTimeout in [electionTimeout, 2*electionTimeout-1]. }

    func (r *raft) sendTimeoutNow(to uint64)
        { Post: sends MsgTimeoutNow to `to`. }

    func (r *raft) abortLeaderTransfer()
        { Post: leadTransferee == None. }

    func (r *raft) committedEntryInCurrentTerm() bool
        { Post: ret == zeroTermOnOutOfBounds(term(committed)) == r.Term. }

    func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message
        { Post: local req appends ReadState and returns empty Message; remote req returns MsgReadIndexResp. }

    func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool
        { Post: rejects only when old(uncommittedSize)>0 && payload>0 && limit exceeded. }

    func (r *raft) reduceUncommittedSize(s entryPayloadSize)
        { Post: subtracts s, saturating at zero. }

    func releasePendingReadIndexMessages(r *raft)
        { Post: drains pending reads only after committedEntryInCurrentTerm(); package-level func. }

    func sendMsgReadIndexResponse(r *raft, m *pb.Message)
        { Post: ReadOnlySafe: MUST addRequest(committed,m), MUST
                recvAck(r.id, readOnly.heartbeatCtx()), MUST bcastHeartbeat();
                ReadOnlyLeaseBased: responseToReadIndexReq at committed
                immediately; package-level func. }
        { MUST NOT: recvAck with m's entry Data/Context in the Safe path. }

Initialization behavior.

    { Pre: c.validate() returns nil and c.Storage.InitialState() returns
           (hs, cs, nil) }
    r := newRaft(c)
    { Post: newLogWithSize, tracker.MakeProgressTracker, and newReadOnly have
            initialized r; Config options have been copied into r; traceInitState(r)
            was called immediately after the struct literal; confchange.Restore(cs)
            was installed through switchToConfig; ConfState equivalence was checked;
            non-empty hs was loaded; c.Applied was applied when non-zero;
            r.becomeFollower(r.Term, None) completed; newRaft logged
            r.trk.VoterNodes(). }
    { Panic: validation, InitialState, confchange.Restore, or ConfState
             equivalence failure. }

Message sending and persistence behavior.

    { Pre: send(m) is called }
    r.send(m)
    { Post: vote/pre-vote messages have caller-supplied non-zero terms;
            other non-local messages receive r.Term; MsgProp and MsgReadIndex
            remain termless; durability responses
            {MsgAppResp, MsgVoteResp, MsgPreVoteResp} are appended to
            msgsAfterAppend; all other messages are appended to msgs; self
            addressing is permitted only for durability responses. }
    { Panic: missing vote/pre-vote term, extra term on other messages, or
             self-addressed immediate message. }

State-transition behavior.

    { Pre: reset(term) is called }
    r.reset(term)
    { Post: term/Vote, lead, elapsed timers, randomized timeout, leader
            transfer, votes, progress, pendingConfIndex, uncommittedSize, and
            readOnly state satisfy the reset contract above. }
    { Frame: r.state is unchanged. }

    { Pre: becomeFollower / becomeCandidate / becomePreCandidate / becomeLeader
           is called }
    transition()
    { Post: the corresponding per-function Hoare contract above holds; only
            becomeCandidate increments Term and records Vote=r.id;
            becomePreCandidate preserves Term, Vote, and all Progress fields
            except vote tallies; becomePreCandidate MUST NOT call reset();
            becomeLeader sets pendingConfIndex to lastIndex before appending
            the empty entry; becomeLeader MUST call BecomeReplicate and
            RecentActive=true on self after reset (Contract 5). }
    { Panic — invalid direct transitions (TestStateTransition in raft_test.go):
            Follower → Leader: panic in becomeLeader
            Leader → Candidate: panic in becomeCandidate
            Leader → PreCandidate: panic in becomePreCandidate
            All other rows in TestStateTransition are legal and MUST NOT panic. }
    { Valid transition summary (normal election path):
            Follower → PreCandidate → Candidate → Leader
            Any role may become Follower; Leader/Candidate/PreCandidate may
            become Leader only from non-Follower states. }

Step behavior.

    { Pre: m == nil }
    err := r.Step(m)
    { Post: err != nil; Frame: r state-machine fields are unchanged. }

    { Pre: m != nil && m.Term == 0 }
    err := r.Step(m)
    { Post: m is treated as local/control input and then handled by direct
            Step cases or r.step. }

    { Pre: m.Term > old(r.Term) }
    err := r.Step(m)
    { Post: MsgVote/MsgPreVote may be suppressed by active lease unless
            Context == campaignTransfer; MsgPreVote and granted MsgPreVoteResp
            do not change local term; all other higher-term messages make r a
            follower at m.Term, with lead=m.From for MsgApp/MsgHeartbeat/MsgSnap
            and lead=None otherwise. }
        { Mandatory — lease-suppression log: Infof ignored vote/pre-vote MUST use
                r.Term (local term), NOT m.GetTerm(), in the "at term %d" field.
                Required by checkquorum, prevote_checkquorum, and
                forget_leader_prevote_checkquorum interaction tests. }

    { Pre: m.Term < old(r.Term) }
    err := r.Step(m)
    { Post: stale MsgApp/MsgHeartbeat under checkQuorum or preVote sends
            MsgAppResp; stale MsgPreVote sends rejected MsgPreVoteResp; stale
            MsgStorageAppendResp does not stableTo entries but applies snapshot
            when present; all other stale messages are ignored and no role
            dispatch occurs. }

    { Pre: m.Type in {MsgHup, MsgStorageAppendResp, MsgStorageApplyResp,
                      MsgVote, MsgPreVote} and term dispatch did not return }
    err := r.Step(m)
    { Post: MsgHup calls hup according to preVote; MsgStorageAppendResp
            stableTo(Index,LogTerm) when Index != 0 and appliedSnap when
            Snapshot != nil; MsgStorageApplyResp applies and reduces
            uncommitted size for Entries; vote/pre-vote grant uses
            canVote == (Vote==from) || (Vote==None && lead==None) ||
            (MsgPreVote && m.Term>r.Term) plus raftLog.isUpToDate; granted
            vote responses MUST use Term=m.Term and MUST omit Reject (leave nil,
            MUST NOT set Reject=false); rejected responses MUST use Term=r.Term
            and Reject=new(true); Vote/electionElapsed change only for granted
            MsgVote. }
        { Mandatory — grant log order: for granted MsgVote/MsgPreVote, MUST
                logger.Infof cast-line with the pre-grant r.Vote value (see
                RAFT_LOG), then send the vote response, and ONLY THEN for
                MsgVote set r.Vote=m.From and r.electionElapsed=0. MUST NOT
                assign r.Vote before the cast Infof (interaction tests expect
                vote:0 in the cast line when previously uncast). }

    { Pre: no direct Step case matched }
    err := r.Step(m)
    { Post: err == r.step(r, m). }

Election behavior.

    { Pre: election timeout elapses }
    tickElection -> Step(MsgHup) -> hup
    { Post: campaign starts only if r is not leader, promotable(), and
            !hasUnappliedConfChanges(); PreVote MUST enter StatePreCandidate and
            MUST send MsgPreVote at Term+1 without changing Term/Vote; real
            election increments Term, records self Vote, sends MsgVote, and
            counts votes through tracker.ProgressTracker / quorum.VoteResult. }

Leader and proposal behavior.

    { Pre: r.state == StateLeader && m.Type == MsgProp }
    err := stepLeader(r, m)
    { Post: empty proposal panics; proposal is dropped iff self progress is nil
            or leadTransferee != None or appendEntry quota rejects it; config
            entries are decoded before append; failed best-effort validation
            rewrites the entry to EntryNormal when validation is enabled;
            otherwise pendingConfIndex is set to lastIndex()+i+1 and config
            proposal is traced; accepted proposals are cloned, term/indexed,
            appended, self-acked by MsgAppResp, and bcastAppend is called. }
    { Mandatory: conf-change validation MUST use
            alreadyPending := (r.pendingConfIndex > r.raftLog.applied), NOT
            (r.pendingConfIndex != 0); becomeLeader's conservative pendingConfIndex
            alone MUST NOT block the first real config proposal once applied has
            caught up; MUST also check alreadyJoint (len(Voters[1])>0),
            wantsLeaveJoint (len(cc.Changes)==0), and reject with EntryNormal
            rewrite when: alreadyPending, or alreadyJoint&&!wantsLeaveJoint, or
            !alreadyJoint&&wantsLeaveJoint; MAY use checkConfChange/Changer for
            structural validation after these guards pass. }

Replication and commit behavior.

    { Pre: leader replication or response handling occurs }
    replication()
    { Post: Next, Match, inflights, probe/replicate/snapshot state, rejection
            hints, and commit propagation are governed only by tracker.Progress
            and raftLog; commit advancement uses
            r.raftLog.maybeCommit(entryID{term:r.Term,index:r.trk.Committed()});
            older-term entries are not committed solely by quorum count. }

    { Pre: r.state == StateLeader && m.Type == MsgAppResp && pr exists }
    stepLeader(r, m)
    { Mandatory — reject branch call order (when m.Reject):
                1. pr.RecentActive = true
                2. nextProbeIdx := m.RejectHint
                3. IF m.LogTerm > 0:
                       nextProbeIdx, _ = r.raftLog.findConflictByTerm(m.RejectHint, m.LogTerm)
                4. IF pr.MaybeDecrTo(m.Index, nextProbeIdx):
                       IF pr.State == StateReplicate: pr.BecomeProbe()  // BEFORE sendAppend
                       Debugf decreased progress ...
                       r.sendAppend(m.From)   // or maybeSendAppend(from, true)
                5. RETURN (do not fall through to accept path)
                Step 4 BecomeProbe is required for StateReplicate; skipping it leaves
                the peer replicating from a rejected index and breaks fast-log-rejection
                and reordered-message tests. }
    { Post: on accept, RecentActive=true; accepted update MUST
            enter when MaybeUpdate(index) OR (pr.Match==m.Index &&
            pr.State==StateProbe); then switch by state: StateProbe ->
            BecomeReplicate; StateSnapshot with Match+1>=firstIndex ->
            Debugf recovered-from-needing-snapshot WHILE pr.State==StateSnapshot,
            then BecomeProbe then BecomeReplicate; StateReplicate ->
            Inflights.FreeLE(index) ONLY in this branch (MUST NOT FreeLE
            unconditionally before the switch); maybeCommit (and
            releasePendingReadIndexMessages + bcastAppend on success) MUST run
            inside the accepted-update block, MUST NOT be gated solely on
            MaybeUpdate returning true; additional appends MUST use
            `for maybeSendAppend(from, false)` only when r.id != from; self
            MsgAppResp from appendEntry MUST NOT trigger maybeSendAppend(self);
            when r.id!=from && !maybeCommit && pr.CanBumpCommit(committed) then
            sendAppend(from) MUST push commit; leader transfer completes with
            sendTimeoutNow when transferee caught up. }
    { MUST NOT: call maybeSendAppend(m.GetFrom(), ...) when m.GetFrom()==r.id;
                 call Inflights.FreeLE outside StateReplicate accept branch. }
    { Mandatory — MsgUnreachable call order in stepLeader:
                IF pr.State == StateReplicate: pr.BecomeProbe()
                Debugf failed-to-send-unreachable
                Logging before BecomeProbe breaks heartbeat_resp_recovers_from_probing. }
    { Mandatory — MsgForgetLeader in stepFollower:
                IF readOnlyLeaseBased: Errorf ignoring; return
                IF r.lead != None: Infof forgetting leader; r.lead = None
                IF r.lead == None: silent no-op (MUST NOT log forgetting leader 0)
                Required by forget_leader interaction test. }

    { Pre: r.state == StateLeader && m.Type == MsgSnapStatus && pr exists }
    stepLeader(r, m)
    { Mandatory — call order (execute exactly):
                1. IF pr.State != StateSnapshot: RETURN
                2. IF !m.Reject:  // success
                       pr.BecomeProbe()
                       Debugf snapshot succeeded ...
                   ELSE:            // failure — order matters
                       pr.PendingSnapshot = 0
                       pr.BecomeProbe()
                       Debugf snapshot failed ...
                3. pr.MsgAppFlowPaused = true    // BOTH branches, after BecomeProbe
                4. RETURN                          // MUST NOT sendAppend here
                Success path MUST NOT call sendAppend immediately (wait for follower
                MsgAppResp or heartbeat). Failure path MUST clear PendingSnapshot
                before BecomeProbe so Next probes from Match+1 not snapshot index.
                Omitting step 3 fails TestSnapshotFailure (MsgAppFlowPaused must be true). }

    { Pre: peer was unreachable or partitioned and later becomes active }
    recovery()
    { Post: MsgUnreachable moves StateReplicate to probe; MsgHeartbeatResp and
            MsgAppResp resume append replication until Match reaches leader
            lastIndex and the peer learns the committed index; the follower
            converges to the quorum committed prefix. }

ReadIndex behavior.

    { Pre: Config.ReadOnlyOption == ReadOnlyLeaseBased }
    c.validate()
    { Post: c.CheckQuorum == true. }

    { Pre: r.state == StateLeader && m.Type == MsgReadIndex }
    stepLeader(r, m)
    { Post: singleton responds immediately at r.raftLog.committed; non-singleton
            with no committed current-term entry appends m to
            pendingReadIndexMessages and does not respond; otherwise
            sendMsgReadIndexResponse(r,m) handles the read. }
        { Mandatory: pendingReadIndexMessages MUST append the message pointer m
                directly; MUST NOT proto.Clone pending reads. }

    { Pre: r.state == StateFollower && m.Type in {MsgProp, MsgReadIndex, MsgReadIndexResp, MsgForgetLeader} }
    stepFollower(r, m)
    { Post: MsgProp forwards to lead when allowed, returns ErrProposalDropped
            when no leader or forwarding disabled; MUST NOT panic on empty
            Entries in stepFollower (leader-only empty MsgProp panic); MsgReadIndex
            drops without leader or forwards to lead; MsgReadIndexResp appends
            ReadState only when exactly one Entry is present; MsgForgetLeader
            clears lead only when readOnly.option != ReadOnlyLeaseBased. }

    { Pre: r.readOnly.option == ReadOnlySafe }
    sendMsgReadIndexResponse / MsgHeartbeatResp maybeAdvance
    { Post: sendMsgReadIndexResponse MUST call addRequest(committed,m), then
            MUST recvAck(r.id, readOnly.heartbeatCtx()) — MUST NOT use the
            request entry Data/Context — then MUST bcastHeartbeat();
            MsgHeartbeatResp MUST handle replication first (sendAppend when
            Match<lastIndex or StateProbe), then MUST recvAck/maybeAdvance only
            when option==ReadOnlySafe && len(m.Context)>0; maybeAdvance returns
            readIndexRequest values and responses MUST use rs.req and rs.index,
            MUST NOT use the leader's later committed index. }
    { MUST NOT: recvAck(r.id, req.GetEntries()[0].Data) or recvAck with user
                 request context in sendMsgReadIndexResponse (heartbeatCtx encodes
                 read-round position, not application request bytes). }

`maybeAdvance` contract (critical for compilation):

    { Pre: rss := r.readOnly.maybeAdvance(r.trk.Voters) }
    for _, rs := range rss { responseToReadIndexReq(rs.req, rs.index) }
    { Post: rss has static type []*readIndexRequest; each response uses the
            stored request and stored queued commit index. }
    { Forbidden: treating rss as []*pb.Message; iterating with req as though it
                 were *pb.Message; using r.raftLog.committed instead of
                 rs.index; testing resp != nil instead of resp.GetTo() != None. }

    { Pre: r.readOnly.option == ReadOnlyLeaseBased or r.trk.IsSingleton() }
    readIndex()
    { Post: response uses r.raftLog.committed immediately without Safe-read
            quorum tracking. }

    { Pre: new leader has not committed an entry in current term }
    stepLeader(MsgReadIndex)
    { Post: request is delayed in pendingReadIndexMessages and no ReadState or
            MsgReadIndexResp is produced. }

Snapshot behavior.

    { Pre: maybeSendSnapshot is reached because entries are unavailable }
    ret := r.maybeSendSnapshot(to, pr)
    { Post: temporarily unavailable snapshots return false; fatal snapshot
            errors or empty snapshots panic; successful snapshots call
            pr.BecomeSnapshot and enqueue MsgSnap. }

    { Pre: r.restore(s) is called }
    ret := r.restore(s)
    { Post: stale snapshots return false; non-follower callers MUST step down at
            Term+1 and return false; snapshots excluding r.id from Voters/Learners/
            VotersOutgoing return false; matching local log term fast-forwards
            commit and returns false; otherwise MUST follow the full restore path
            in the restore() Mandatory block (raftLog.restore, MakeProgressTracker,
            confchange.Restore, switchToConfig) and ret == true. }

Configuration-change behavior.

    { Pre: configuration change is proposed }
    stepLeader(MsgProp)
    { Post: the change remains a log entry; pendingConfIndex may be set; active
            membership is unchanged until applyConfChange after commitment and
            application. }

    { Pre: committed ConfChangeV2 is applied }
    cs := r.applyConfChange(cc)
    { Post: confchange.Changer uses Simple, EnterJoint, or LeaveJoint; the
            resulting tracker config/progress is installed through
            switchToConfig. }

    { Pre: switchToConfig(cfg,trk) is called }
    cs := r.switchToConfig(cfg,trk)
    { Post: tracker config/progress installed; isLearner updated; removed or
            demoted leader steps down iff stepDownOnRemoval; leader probes peers
            or advances commit; transfer aborts when transferee is not a voter;
            Frame: r.pendingConfIndex MUST be unchanged by switchToConfig. }

Leader-transfer behavior.

    { Pre: follower receives MsgTransferLeader }
    stepFollower(r, m)
    { Post: message is forwarded to known leader; if no leader is known it is
            dropped. }

    { Pre: leader receives MsgTransferLeader from transferee }
    stepLeader(r, m)
    { Post: learner transferees are ignored. }
        { Mandatory — ordering: if leadTransferee != None and transferee equals
                the in-progress leadTransferee, ignore duplicate; if
                leadTransferee != None and transferee differs, MUST
                abortLeaderTransfer() and log abort-previous-transfer BEFORE any
                other action; if transferee == r.id (self-transfer), MUST return
                after aborting a different in-progress transfer (leadTransferee
                becomes None) without starting a new transfer. Only then handle a
                third-party transferee: set leadTransferee, reset electionElapsed,
                MsgTimeoutNow if caught up else sendAppend. }
        { MUST NOT: return early on self-transfer before aborting a pending
                     transfer to a different peer. }

    { Pre: follower/candidate receives MsgTimeoutNow }
    stepFollower/stepCandidate(r, m)
    { Post: follower calls hup(campaignTransfer) without PreVote; candidate
            ignores MsgTimeoutNow. }

Detailed algorithm contracts (mandatory reference)
==================================================

The seven contracts below expand high-level Post conditions into exact steps.
Generated code MUST match these sequences field-for-field. Each contract maps to
unit/interaction tests that fail when steps are reordered, omitted, or simplified.

Contract 1 — handleAppendEntries reject hint (follower)
-------------------------------------------------------

Symptom when wrong: TestFollowerCheckMsgApp gets RejectHint/LogTerm mismatch;
TestFastLogRejection subtests fail; snapshot AppResp-behind interaction fails.

    IF m.Index < r.raftLog.committed → ack at committed, return
    IF maybeAppend succeeds → ack at lastnewi, return
    hintIndex := min(m.Index, r.raftLog.lastIndex())   // NOT m.Index alone
    hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.LogTerm)
    send reject MsgAppResp{Index:m.Index, RejectHint:hintIndex, LogTerm:hintTerm}

Contract 3 — handleSnapshot MsgAppResp.Index (follower)
-------------------------------------------------------

Symptom when wrong: leader misjudges follower progress after snapshot; interaction
snapshot_succeed_via_app_resp_behind expects LogTerm from correct Index.

    restored := restore(s)
    IF restored:
        MsgAppResp.Index = r.raftLog.lastIndex()
    ELSE:
        MsgAppResp.Index = r.raftLog.committed

Contract 4 — restore full path (follower snapshot install)
----------------------------------------------------------

Symptom when wrong: TestSnapshotFailure; stale Progress after snapshot;
promotable/leader restore leaves wrong Match/Next.

    // early exits return false (stale, non-follower, not in conf, matchTerm fast-fwd)
    last := r.raftLog.lastEntryID()   // for fast-forward path only
    IF matchTerm: commitTo; Infof fast-forwarded with that last; return false
    r.raftLog.restore(s)
    r.trk = tracker.MakeProgressTracker(r.trk.MaxInflight, r.trk.MaxInflightBytes)
    cfg, prs, err := confchange.Restore(Changer{Tracker:r.trk, LastIndex:r.raftLog.lastIndex()}, cs)
    switchToConfig(cfg, prs)
    last = r.raftLog.lastEntryID()   // AFTER restore — for restored-snapshot Infof
    Infof restored snapshot with last.index/last.term → return true

Contract 5 — becomeLeader self progress (leader election win)
-------------------------------------------------------------

Symptom when wrong: TestMsgAppFlowControlRecvHeartbeat; leader self not in
StateReplicate; inflight flow control never pauses correctly.

    reset(r.Term) → state=Leader → pr.BecomeReplicate(); pr.RecentActive=true
    pendingConfIndex = lastIndex() → appendEntry(noop)

Contract 6 — MsgSnapStatus aftermath (leader)
-------------------------------------------

Symptom when wrong: TestSnapshotFailure expects MsgAppFlowPaused==true after
snapshot status; immediate sendAppend causes duplicate/conflicting probes.

    IF pr.State != StateSnapshot: return
  success: BecomeProbe()
  failure: PendingSnapshot=0; BecomeProbe()
    MsgAppFlowPaused = true
    return   // no sendAppend

Contract 9 — appliedTo joint auto-leave (leader)
------------------------------------------------

Symptom when wrong: TestRawNodeJointAutoLeave — no LeaveJoint entry proposed after
joint config applied while Config.AutoLeave is set.

    newApplied := max(index, oldApplied)
    raftLog.appliedTo(newApplied, size)
    IF StateLeader && r.trk.Config.AutoLeave && newApplied >= pendingConfIndex:
        Step(confChangeToMsg(nil))

Contract 10 — stepLeader MsgAppResp reject (leader)
---------------------------------------------------

Symptom when wrong: TestFastLogRejection, TestLogReplicationWithReorderedMessage;
leader keeps StateReplicate after rejection instead of probing.

    IF m.Reject:
        nextProbeIdx := m.RejectHint
        IF m.LogTerm > 0: nextProbeIdx, _ = findConflictByTerm(RejectHint, LogTerm)
        IF MaybeDecrTo(m.Index, nextProbeIdx):
            IF pr.State == StateReplicate: pr.BecomeProbe()
            sendAppend(from)
        return

Common forbidden simplifications.

The following patterns appear in broken generated code and MUST NOT be used:
- Missing package-level `errBreak`, or substituting ad-hoc scan errors.
- `return found || err != nil` from `hasUnappliedConfChanges`.
- Calling `hup` directly from `tickElection` instead of `Step(MsgHup)`.
- Calling `bcastAppend` inside `becomeLeader` instead of `stepCandidate`.
- MUST NOT call `maybeCommit` only when `MaybeUpdate` returned true.
- Factoring vote handling into `handleVoteRequest` with semantics that diverge
  from inline `Step` grant/reject rules.
- Omitting `pendingConfIndex = lastIndex()` in `becomeLeader`.
- Using `increaseUncommittedSize` logic that rejects empty entries or ignores
  the `uncommittedSize > 0 && s > 0` guard.
- MUST NOT call `reset()` from `becomePreCandidate()`.
- MUST assign `pr.Inflights = tracker.NewInflights(...)` BEFORE calling
  `pr.BecomeProbe()` in `reset()`.
- MUST NOT call `maybeSendAppend(r.id, ...)` after processing the leader's own
  `MsgAppResp`.
- MUST NOT set `Reject: new(false)` on granted vote responses (MUST omit/nil).
- MUST NOT pass user ReadIndex request bytes to `readOnly.recvAck` in
  `sendMsgReadIndexResponse`; MUST use `readOnly.heartbeatCtx()`.
- MUST NOT load append entries in `maybeSendAppend` while `StateReplicate &&
  Inflights.Full()`.
- MUST NOT set `r.pendingConfIndex = 0` inside `switchToConfig` (only `reset()`
  clears it).
- MUST NOT treat `pendingConfIndex != 0` as "conf change already pending"; use
  `pendingConfIndex > r.raftLog.applied`.
- MUST NOT call `Inflights.FreeLE` before the accepted MsgAppResp state switch.
- MUST NOT handle `MsgSnapStatus` unless `pr.State == StateSnapshot`.
- MUST NOT set `Type: EntryNormal` on the leader noop entry in `becomeLeader`.
- MUST NOT cap `MsgApp.Commit` to `prevIndex+len(ents)` on the leader send path.
- MUST NOT call `findConflictByTerm(m.Index, ...)` in `handleAppendEntries` reject
  without `hintIndex := min(m.Index, r.raftLog.lastIndex())` first.
- MUST NOT send `handleSnapshot` MsgAppResp with `Index=committed` when restore
  succeeded; use `lastIndex()` on success.
- MUST NOT `confchange.Restore` during snapshot restore without first remaking
  `r.trk` via `tracker.MakeProgressTracker`.
- MUST NOT skip `pr.BecomeReplicate()` / `RecentActive=true` for self in
  `becomeLeader`.
- MUST NOT omit `pr.MsgAppFlowPaused=true` after handling `MsgSnapStatus`.
- MUST NOT call `sendAppend` immediately after successful `MsgSnapStatus`.
- MUST NOT check self-transfer before aborting a different `leadTransferee`.
- MUST NOT assign `r.Vote` before the cast Infof in inline vote grant.
- MUST NOT use `oldApplied < pendingConfIndex <= index` as the auto-leave trigger.
- MUST NOT omit `pr.BecomeProbe()` on `StateReplicate` when handling rejected
  `MsgAppResp` before `sendAppend`.
- MUST NOT `proto.Clone` messages into `pendingReadIndexMessages`.
- MUST NOT omit invalid-transition panics in becomeLeader / becomeCandidate /
  becomePreCandidate (TestStateTransition).
- MUST NOT use m.GetTerm() in checkQuorum lease-suppression Infof; use r.Term.
- MUST NOT capture lastEntryID for restore Infof before raftLog.restore(s).
- MUST NOT log recovered-from-needing-snapshot after BecomeProbe/BecomeReplicate
  on StateSnapshot MsgAppResp accept (log while still StateSnapshot).
- MUST NOT log MsgUnreachable before BecomeProbe on StateReplicate peers.
- MUST NOT log MsgForgetLeader when r.lead == None.
- MUST NOT call becomeFollower before switched-to-configuration Infof in
  switchToConfig leader-removal path.

Replication wire semantics (etcd module reference behavior).

These rules restate the Mandatory blocks above for quick lookup:

    MsgApp (leader send):     Commit = r.raftLog.committed (never capped on send)
    MsgHeartbeat (leader):    Commit = min(pr.Match, r.raftLog.committed)
    MsgApp (follower apply):  commitTo(min(m.Commit, lastnewi)) inside maybeAppend
    MsgHeartbeat (follower):  commitTo(m.Commit)

etcdraft.tla caps leader append commit to lastEntry for model checking; the
generated Go code MUST follow the MsgApp row above, not the TLA leader-send cap.

