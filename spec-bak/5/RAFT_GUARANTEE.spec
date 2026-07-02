TARGET
======

Generate exactly one file: raft.go (package raft).

It must be a drop-in replacement for the etcd raft module's core state
machine. Use only the infrastructure described in RELY; do not generate
or modify any other source files. Implement the algorithm per
spec/etcdraft.tla.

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
                     handling the rand.Int error differently from raft.go. }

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
        { MUST NOT: load entries while StateReplicate && Inflights.Full()
                     (causes Inflights.Add panic or replication stall). }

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
        { Post: applies max(index, old(applied)); may propose auto-leave. }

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
        { Post: install role-specific step/tick/state per State-transition behavior. }

    func (r *raft) becomePreCandidate()
        { Post: step=stepCandidate, tick=tickElection, lead=None,
                state=StatePreCandidate; MUST call trk.ResetVotes() only; Term
                and Vote MUST remain unchanged; Frame: progress Match/Next/
                Inflights and readOnly queue MUST remain unchanged. }
        { MUST NOT: call reset() or otherwise clear replication progress. }

    func (r *raft) becomeLeader()
        { Post: install role-specific step/tick/state per State-transition behavior;
                MUST append leader noop via appendEntry(&pb.Entry{Data: nil}) only;
                MUST NOT set Entry.Type on the noop (leave nil, not EntryNormal). }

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
        { Post: maybeAppend or reject with findConflictByTerm hint; sends MsgAppResp. }
        { Post: on reject, SHOULD logger.Debugf the prev/leader index-term and
                follower conflict hint (required by interaction tests). }

    func (r *raft) handleHeartbeat(m *pb.Message)
        { Post: commitTo(m.Commit), then MsgHeartbeatResp with Context. }

    func (r *raft) handleSnapshot(m *pb.Message)
        { Post: EnsureSnapshot, restore if valid, send MsgAppResp; returns no error. }

    func (r *raft) restore(s *pb.Snapshot) bool
        { Post: rejects stale/invalid/non-follower snapshots; otherwise restores log/config. }
        { Post: if r.state != StateFollower, MUST becomeFollower(r.Term+1, None)
                and return false (defense-in-depth; normal path is follower-only). }

    func (r *raft) promotable() bool
        { Post: ret == self progress exists && !learner && !hasNextOrInProgressSnapshot(). }

    func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState
        { Post: Changer Simple/EnterJoint/LeaveJoint, then switchToConfig. }

    func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState
        { Post: installs config/progress; updates learner, stepdown/probe/commit/transfer. }
        { Mandatory: MUST NOT assign r.pendingConfIndex = 0 (only reset() clears it);
                applyConfChange/switchToConfig MUST preserve pendingConfIndex so the
                leader still tracks the last proposed config-change log index until
                applied; MUST logger.Infof switched-to-configuration after install. }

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
            the empty entry. }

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
    { Post: on reject, MaybeDecrTo with optional findConflictByTerm hint then
            sendAppend(from); on accept, RecentActive=true; accepted update MUST
            enter when MaybeUpdate(index) OR (pr.Match==m.Index &&
            pr.State==StateProbe); then switch by state: StateProbe ->
            BecomeReplicate; StateSnapshot with Match+1>=firstIndex ->
            BecomeProbe then BecomeReplicate; StateReplicate ->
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

    { Pre: r.state == StateLeader && m.Type == MsgSnapStatus && pr exists }
    stepLeader(r, m)
    { Post: MUST return immediately unless pr.State==StateSnapshot; on success
            (!Reject) BecomeProbe then resume append; on failure MUST set
            PendingSnapshot=0 before BecomeProbe (order matters). }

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
            commit and returns false; otherwise raftLog.restore and
            confchange.Restore rebuild state and ret == true. }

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
    { Post: learner transferees and self-transfer are ignored; different prior
            transfer is aborted; leadTransferee is set; electionElapsed is reset;
            caught-up target receives MsgTimeoutNow, otherwise sendAppend catches
            it up. }

    { Pre: follower/candidate receives MsgTimeoutNow }
    stepFollower/stepCandidate(r, m)
    { Post: follower calls hup(campaignTransfer) without PreVote; candidate
            ignores MsgTimeoutNow. }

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

