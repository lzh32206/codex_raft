RAFT_LOG
========

Logging contract for the generated `raft.go` state machine.

Authority: companion to `RAFT_GUARANTEE.spec`. This file does not change
algorithmic behavior; it only specifies when and how `r.logger` must emit
messages so that unit tests and datadriven interaction tests match expected
output. Each log entry is tied to a GUARANTEE function contract.

Use `c.Logger` (field `r.logger`). Never write to stdout/stderr directly.
All formats below are the literal `format` strings passed to `Infof`,
`Debugf`, `Warningf`, `Errorf`, or `Panicf`.

General rules
-------------

Log levels (etcd `raft.Logger`):

    Debug   — replication details, ignored messages, transfer edge cases
    Info    — state transitions, elections, votes, snapshots, config changes
    Warning — refused campaigns, quota drops, defensive snapshot paths
    Error   — protocol/format violations (rare)
    Panic   — invariant violations (not interaction-tested)

Formatting conventions:

    Node IDs     — always `%x` (lowercase hex, e.g. `1`, `a`, not decimal).
    MessageType  — `%s` on `pb.MessageType` or `m.GetType()` prints the enum
                   name (`MsgVote`, `MsgPreVote`, `MsgApp`, …).
    tracker.Config — `%s` (calls `Config.String()`), NEVER `%v`.
                     Example: `voters=(1 2 3)` or `voters=(1 2 3) learners=(4)`.
    tracker.Progress — `%s` on `*tracker.Progress` (calls `Progress.String()`).
                       Example: `StateProbe match=11 next=12 paused inactive`.
    StateType    — `%v` on `r.state` prints `StateFollower`, `StateLeader`, ….

Peer list for `newRaft` ONLY:

    Build `[]string` with `fmt.Sprintf("%x", id)` for each voter, then
    `strings.Join(nodesStrs, ",")` — commas, NO spaces.
    Result: `[peers: [1,2,3], ...]` NOT `[peers: [1 2 3], ...]`.

Interaction tests capture logs as:

    INFO <message body>
    DEBUG <message body>
    WARN <message body>

Do not prefix with node id outside the format string (the format itself
starts with `%x` where needed). Do not add extra punctuation or reword.

Startup and configuration
-------------------------

newRaft — after `becomeFollower(r.Term, None)`:

    Level: Info
    When:  always, once per `newRaft` call
    Func:  newRaft
    Format:
        "newRaft %x [peers: [%s], term: %d, commit: %d, applied: %d, lastindex: %d, lastterm: %d]"
    Args:
        r.id,
        strings.Join(nodesStrs, ","),  // comma-separated %x voter ids
        r.Term,
        r.raftLog.committed,
        r.raftLog.applied,
        lastID.index,   // from r.raftLog.lastEntryID()
        lastID.term

switchToConfig — after installing cfg/trk:

    Level: Info
    When:  always after r.trk.Config/r.trk.Progress are installed and
           traceConfChangeEvent, and BEFORE any becomeFollower on leader removal
    Func:  switchToConfig
    Format:
        "%x switched to configuration %s"
    Args:
        r.id, r.trk.Config   // Config.String(), e.g. voters=(1 2 3)
    Note:   On leader step-down due to removal/demotion, this log MUST appear
            before the became-follower Infof from becomeFollower
            (confchange_v1_remove_leader_stepdown).

State transitions
-----------------

becomeFollower — end of function (after traceBecomeFollower):

    Level: Info
    Format: "%x became follower at term %d"
    Args:   r.id, r.Term

becomeCandidate — end of function:

    Level: Info
    Format: "%x became candidate at term %d"
    Args:   r.id, r.Term

becomePreCandidate — end of function:

    Level: Info
    Format: "%x became pre-candidate at term %d"
    Args:   r.id, r.Term

becomeLeader — after successful noop appendEntry:

    Level: Info
    Format: "%x became leader at term %d"
    Args:   r.id, r.Term

Election and campaigning
------------------------

hup — after promotable/unapplied-conf checks pass, BEFORE `r.campaign(t)`:

    Level: Info
    When:  state != StateLeader and about to campaign
    Format: "%x is starting a new election at term %d"
    Args:   r.id, r.Term

hup — already leader:

    Level: Debug
    Format: "%x ignoring MsgHup because already leader"
    Args:   r.id

hup — not promotable:

    Level: Warning
    Format: "%x is unpromotable and can not campaign"
    Args:   r.id
    Note:   exact string "can not" (two words), not "cannot".

hup — unapplied conf changes:

    Level: Warning
    Format: "%x cannot campaign at term %d since there are still pending configuration changes to apply"
    Args:   r.id, r.Term

campaign — defensive, not promotable:

    Level: Warning
    Format: "%x is unpromotable; campaign() should have been called"
    Args:   r.id

campaign — for each remote voter (skip self), BEFORE sending MsgVote/MsgPreVote:

    Level: Info
    When:  id != r.id in voter loop
    Format: "%x [logterm: %d, index: %d] sent %s request to %x at term %d"
    Args:
        r.id,
        last.term,    // r.raftLog.lastEntryID()
        last.index,
        voteMsg,      // pb.MsgVote or pb.MsgPreVote (prints "MsgVote" / "MsgPreVote")
        id,           // peer
        r.Term        // NOTE: current r.Term, NOT future pre-vote term

poll — on every RecordVote:

    Level: Info
    When:  v == true (grant):
        Format: "%x received %s from %x at term %d"
        Args:   r.id, t, id, r.Term
    When:  v == false (reject):
        Format: "%x received %s rejection from %x at term %d"
        Args:   r.id, t, id, r.Term

stepCandidate — after poll on vote response:

    Level: Info
    Format: "%x has received %d %s votes and %d vote rejections"
    Args:   r.id, gr, m.GetType(), rj

stepCandidate — ignore MsgTimeoutNow:

    Level: Debug
    Format: "%x [term %d state %v] ignored MsgTimeoutNow from %x"
    Args:   r.id, r.Term, r.state, m.GetFrom()

Ticks
-----

tickElection — Step(MsgHup) error:

    Level: Debug
    Format: "error occurred during election: %v"
    Args:   err

tickHeartbeat — Step(MsgCheckQuorum) or Step(MsgBeat) error:

    Level: Debug
    Format: "error occurred during checking sending heartbeat: %v"
    Args:   err

Step — term and vote handling
-----------------------------

Higher term — lease suppresses MsgVote/MsgPreVote:

    Level: Info
    When:  m.Term > r.Term, vote/pre-vote, checkQuorum lease active, not transfer
    Format:
        "%x [logterm: %d, index: %d, vote: %x] ignored %s from %x [logterm: %d, index: %d] at term %d: lease is not expired (remaining ticks: %d)"
    Args:
        r.id, last.term, last.index, r.Vote,
        m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term,
        r.electionTimeout - r.electionElapsed
    Note:   The final "at term %d" MUST be r.Term (local term), NOT m.GetTerm().
            PreVote/candidate messages carry Term+1; local term is unchanged while
            lease suppresses the vote. Required by checkquorum, prevote_checkquorum,
            forget_leader_prevote_checkquorum.

Higher term — default follower step-down (NOT MsgPreVote, NOT granted PreVoteResp):

    Level: Info
    When:  before becomeFollower for higher-term messages
    Format: "%x [term: %d] received a %s message with higher term from %x [term: %d]"
    Args:   r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm()
    Note:   Required by snapshot_succeed_via_app_resp interaction tests when
            follower first hears from leader.

Lower term — stale MsgPreVote:

    Level: Info
    Format:
        "%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d"
    Args:
        r.id, last.term, last.index, r.Vote,
        m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term

Lower term — stale MsgStorageAppendResp with index:

    Level: Info
    Format: "%x [term: %d] ignored entry appends from a %s message with lower term [term: %d]"
    Args:   r.id, r.Term, m.GetType(), m.GetTerm()

Lower term — other ignored messages:

    Level: Info
    Format: "%x [term: %d] ignored a %s message with lower term from %x [term: %d]"
    Args:   r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm()

Inline MsgVote / MsgPreVote grant:

    Level: Info
    Format:
        "%x [logterm: %d, index: %d, vote: %x] cast %s for %x [logterm: %d, index: %d] at term %d"
    Args:
        r.id, lastID.term, lastID.index, r.Vote,
        m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term
    Note:   r.Vote in the cast line is the value BEFORE recording the grant.
            Emit this Infof, send the vote response, then set r.Vote=m.From for
            MsgVote. Interaction tests expect vote:0 (None) when first granting.

Inline MsgVote / MsgPreVote reject:

    Level: Info
    Format:
        "%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d"
    Args:
        r.id, lastID.term, lastID.index, r.Vote,
        m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term

stepLeader — quorum step-down:

    Level: Warning
    Format: "%x stepped down to follower since quorum is not active"
    Args:   r.id

stepLeader — proposals and config changes
-----------------------------------------

Empty MsgProp:

    Level: Panic
    Format: "%x stepped empty MsgProp"
    Args:   r.id

Transfer in progress, drop proposal:

    Level: Debug
    Format: "%x [term %d] transfer leadership to %x is in progress; dropping proposal"
    Args:   r.id, r.Term, r.leadTransferee

Conf change refused at proposal time:

    Level: Info
    Format: "%x ignoring conf change %s at config %s: %s"
    Args:   r.id, DescribeConfChange(cc), r.trk.Config, failedCheck

No progress for MsgAppResp sender:

    Level: Debug
    Format: "%x no progress available for %x"
    Args:   r.id, m.GetFrom()

appendEntry — quota exceeded:

    Level: Warning
    Format: "%x appending new entries to log would exceed uncommitted entry size limit; dropping proposal"
    Args:   r.id

Replication (stepLeader)
------------------------

MsgAppResp reject — after MaybeDecrTo succeeds:

    Level: Debug
    Format: "%x received MsgAppResp(rejected, hint: (index %d, term %d)) from %x for index %d"
    Args:   r.id, m.GetRejectHint(), m.GetLogTerm(), m.GetFrom(), m.GetIndex()

MsgAppResp reject — after MaybeDecrTo, before sendAppend:

    Level: Debug
    Format: "%x decreased progress of %x to [%s]"
    Args:   r.id, m.GetFrom(), pr

MsgAppResp accept — snapshot recovery:

    Level: Debug
    When:  pr.State == StateSnapshot && pr.Match+1 >= r.raftLog.firstIndex()
    Format: "%x recovered from needing snapshot, resumed sending replication messages to %x [%s]"
    Args:   r.id, m.GetFrom(), pr
    Note:   Emit WHILE pr is still StateSnapshot (before BecomeProbe and
            BecomeReplicate). Interaction tests expect bracket text like
            `StateSnapshot match=N next=M paused pendingSnap=K`, not StateReplicate.
            Required by confchange_v1_add_single and all confchange_v2_* snapshot paths.

Leader transfer complete on AppResp:

    Level: Info
    Format: "%x sent MsgTimeoutNow to %x after received MsgAppResp"
    Args:   r.id, m.GetFrom()

MsgSnapStatus success:

    Level: Debug
    Format: "%x snapshot succeeded, resumed sending replication messages to %x [%s]"
    Args:   r.id, m.GetFrom(), pr
    Note:   Log after BecomeProbe; then set MsgAppFlowPaused=true; do NOT sendAppend
            (GUARANTEE Contract 6).

MsgSnapStatus failure:

    Level: Debug
    Format: "%x snapshot failed, resumed sending replication messages to %x [%s]"
    Args:   r.id, m.GetFrom(), pr
    Note:   PendingSnapshot=0 before BecomeProbe; then MsgAppFlowPaused=true;
            do NOT sendAppend (GUARANTEE Contract 6).

MsgUnreachable:

    Level: Debug
    When:  always when handling MsgUnreachable (even if progress unchanged)
    Format: "%x failed to send message to %x because it is unreachable [%s]"
    Args:   r.id, m.GetFrom(), pr
    Note:   IF pr.State == StateReplicate, MUST call pr.BecomeProbe() BEFORE this
            Debugf so the bracket shows StateProbe (not StateReplicate).
            Required by heartbeat_resp_recovers_from_probing interaction test.

Leader transfer (stepLeader MsgTransferLeader)
----------------------------------------------

Learner transferee:

    Level: Debug
    Format: "%x is learner. Ignored transferring leadership"
    Args:   r.id

Duplicate transfer to same node:

    Level: Info
    Format: "%x [term %d] transfer leadership to %x is in progress, ignores request to same node %x"
    Args:   r.id, r.Term, leadTransferee, leadTransferee

Abort previous transfer:

    Level: Info
    Format: "%x [term %d] abort previous transferring leadership to %x"
    Args:   r.id, r.Term, lastLeadTransferee

Transfer to self:

    Level: Debug
    Format: "%x is already leader. Ignored transferring leadership to self"
    Args:   r.id

Start transfer:

    Level: Info
    Format: "%x [term %d] starts to transfer leadership to %x"
    Args:   r.id, r.Term, leadTransferee

Immediate MsgTimeoutNow:

    Level: Info
    Format: "%x sends MsgTimeoutNow to %x immediately as %x already has up-to-date log"
    Args:   r.id, leadTransferee, leadTransferee

Snapshot send (leader)
----------------------

maybeSendSnapshot — peer inactive:

    Level: Debug
    Format: "ignore sending snapshot to %x since it is not recently active"
    Args:   to

maybeSendSnapshot — temporarily unavailable:

    Level: Debug
    Format: "%x failed to send snapshot to %x because snapshot is temporarily unavailable"
    Args:   r.id, to

maybeSendSnapshot — success (BEFORE pr.BecomeSnapshot):

    Level: Debug
    Format: "%x [firstindex: %d, commit: %d] sent snapshot[index: %d, term: %d] to %x [%s]"
    Args:
        r.id, r.raftLog.firstIndex(), r.raftLog.committed,
        sindex, sterm, to, pr
    Note:   Log while pr is still in probe/replicate state; interaction tests
            expect StateProbe in the bracket, not StateSnapshot.

maybeSendSnapshot — after BecomeSnapshot:

    Level: Debug
    Format: "%x paused sending replication messages to %x [%s]"
    Args:   r.id, to, pr
    Note:   Emit only after pr.BecomeSnapshot(sindex).

Follower append and snapshot
----------------------------

handleAppendEntries — reject path (before sending MsgAppResp):

    Level: Debug
    When:  maybeAppend failed
    Format: "%x [logterm: %d, index: %d] rejected MsgApp [logterm: %d, index: %d] from %x"
    Args:
        r.id,
        r.raftLog.zeroTermOnOutOfBounds(r.raftLog.term(m.GetIndex())),
        m.GetIndex(),
        m.GetLogTerm(),
        m.GetIndex(),
        m.GetFrom()
    Note:   NOT the alternate wording with "prev index" / "leader commit".
            Interaction tests expect this exact bracket layout.

handleSnapshot — restore succeeded:

    Level: Info
    Format: "%x [commit: %d] restored snapshot [index: %d, term: %d]"
    Args:   r.id, r.raftLog.committed, sindex, sterm
    Note:   Follow with MsgAppResp.Index = r.raftLog.lastIndex() (GUARANTEE Contract 3).

handleSnapshot — restore ignored:

    Level: Info
    Format: "%x [commit: %d] ignored snapshot [index: %d, term: %d]"
    Args:   r.id, r.raftLog.committed, sindex, sterm
    Note:   Follow with MsgAppResp.Index = r.raftLog.committed (GUARANTEE Contract 3).

restore — fast-forward commit:

    Level: Info
    Format: "%x [commit: %d, lastindex: %d, lastterm: %d] fast-forwarded commit to snapshot [index: %d, term: %d]"
    Args:   r.id, r.raftLog.committed, last.index, last.term, id.index, id.term
    Note:   Capture `last := r.raftLog.lastEntryID()` BEFORE commitTo(index) on the
            matchTerm fast-forward path (pre-restore log tail).

restore — full restore:

    Level: Info
    Format: "%x [commit: %d, lastindex: %d, lastterm: %d] restored snapshot [index: %d, term: %d]"
    Args:   r.id, r.raftLog.committed, last.index, last.term, id.index, id.term
    Note:   Capture `last := r.raftLog.lastEntryID()` AFTER r.raftLog.restore(s) and
            r.switchToConfig(cfg, prs). MUST NOT use pre-restore lastEntryID (empty
            follower logs show lastindex:0,lastterm:0 and fail snapshot/confchange tests).

restore — non-follower caller:

    Level: Warning
    Format: "%x attempted to restore snapshot as leader; should never happen"
    Args:   r.id

restore — id not in ConfState:

    Level: Warning
    Format: "%x attempted to restore snapshot but it is not in the ConfState %v; should never happen"
    Args:   r.id, cs

Joint config auto-leave (appliedTo)
-----------------------------------

Trigger (not logged): when r.state==StateLeader && r.trk.Config.AutoLeave &&
newApplied >= r.pendingConfIndex after appliedTo, call confChangeToMsg(nil) and
Step it. Do not use oldApplied < pendingConfIndex <= index.

appliedTo — auto-leave Step failed:

    Level: Debug
    Format: "not initiating automatic transition out of joint configuration %s: %v"
    Args:   r.trk.Config, err

appliedTo — auto-leave Step succeeded:

    Level: Info
    Format: "initiating automatic transition out of joint configuration %s"
    Args:   r.trk.Config

stepFollower
------------

No leader, drop proposal:

    Level: Info
    Format: "%x no leader at term %d; dropping proposal"
    Args:   r.id, r.Term

Forwarding disabled:

    Level: Info
    Format: "%x not forwarding to leader %x at term %d; dropping proposal"
    Args:   r.id, r.lead, r.Term

No leader, drop transfer:

    Level: Info
    Format: "%x no leader at term %d; dropping leader transfer msg"
    Args:   r.id, r.Term

MsgForgetLeader (lease-based):

    Level: Error
    Format: "ignoring MsgForgetLeader due to ReadOnlyLeaseBased"
    Args:   none

MsgForgetLeader (allowed):

    Level: Info
    When:  r.lead != None only
    Format: "%x forgetting leader %x at term %d"
    Args:   r.id, r.lead, r.Term
    Note:   When r.lead == None, MUST NOT emit this log (silent no-op).
            Required by forget_leader interaction test (second forget-leader).

MsgTimeoutNow — start election:

    Level: Info
    Format: "%x [term %d] received MsgTimeoutNow from %x and starts an election to get leadership."
    Args:   r.id, r.Term, m.GetFrom()
    Note:   trailing period is required.

No leader, drop read index:

    Level: Info
    Format: "%x no leader at term %d; dropping index reading msg"
    Args:   r.id, r.Term

Invalid MsgReadIndexResp:

    Level: Error
    Format: "%x invalid format of MsgReadIndexResp from %x, entries count: %d"
    Args:   r.id, m.GetFrom(), len(m.GetEntries())

ReadIndex
---------

releasePendingReadIndexMessages — wrong term:

    Level: Error
    Format: "pending MsgReadIndex should be released only after first commit in current term"
    Args:   none

loadState — bad commit:

    Level: Panic
    Format: "%x state.commit %d is out of range [%d, %d]"
    Args:   r.id, state.GetCommit(), r.raftLog.committed, r.raftLog.lastIndex()

send() panics (not interaction-tested)
------------------------------------------------------

    Panicf("term should be set when sending %s", m.GetType())
    Panicf("term should not be set when sending %s (was %d)", m.GetType(), m.GetTerm())
    Panicf("message should not be self-addressed when sending %s", m.GetType())

State-transition panics (not interaction-tested)
------------------------------------------------

These panics are required by TestStateTransition in raft_test.go. Exact strings:

    becomeLeader from StateFollower:
        panic("invalid transition [follower -> leader]")
    becomeCandidate from StateLeader:
        panic("invalid transition [leader -> candidate]")
    becomePreCandidate from StateLeader:
        panic("invalid transition [leader -> pre-candidate]")

See GUARANTEE become* Panic clauses. No logger output precedes these panics.

Forbidden log deviations
------------------------

The following divergences cause interaction test failures and MUST NOT be used:

- Using m.GetTerm() instead of r.Term in checkQuorum lease-suppression Infof.
- Logging restore full-restore lastindex/lastterm from pre-restore lastEntryID.
- Logging recovered-from-needing-snapshot after BecomeProbe on StateSnapshot path.
- Logging MsgUnreachable before BecomeProbe when peer was StateReplicate.
- Logging forgetting leader when r.lead == None.
- Logging became-follower before switched-to-configuration on leader removal.
- Omitting `"%x is starting a new election at term %d"` in `hup`.
- Omitting `"%x [logterm: %d, index: %d] sent %s request to %x at term %d"`
  in `campaign` for remote voters.
- Omitting `"%x [term: %d] received a %s message with higher term from %x [term: %d]"`
  in `Step` when stepping down to higher term.
- Using `%v` instead of `%s` for `r.trk.Config` in switchToConfig log.
- newRaft peers formatted with spaces instead of commas.
- handleAppendEntries reject debug using custom field names (`prev index`,
  `leader commit`, `hint index`) instead of the bracket form in this spec.
- Replacing required strings with paraphrases (`failed to propose auto-leave`,
  `lease is active with leader`, `ignored MsgHup`, etc.).
- Logging only on some code paths when this spec requires unconditional logs
  (e.g. MsgUnreachable debug must always fire).

Implementation checklist for LLM
--------------------------------

When adding or fixing logs in `raft.go`:

1. Locate the function in `RAFT_GUARANTEE.spec`.
2. Copy the exact format string and argument order from this file.
3. Place the log at the same control-flow point (before/after the same call).
4. Use the same level (Info vs Debug vs Warning).
5. Run `go test -run TestInteraction -count=1 .` and `go test -run TestStateTransition .`
   to verify interaction logs and state-transition panics respectively.
6. For each log entry, verify call-order Notes in this file match GUARANTEE
   Mandatory blocks (especially switchToConfig, restore, MsgUnreachable,
   snapshot-recovery Debugf).

Reference map (GUARANTEE function → primary logs)
------------------------------------------------

    newRaft              → newRaft peers line
    hup                  → is starting a new election
    become*              → became follower/candidate/pre-candidate/leader
    campaign             → sent %s request to %x
    poll                 → received %s / rejection
    Step                 → higher/lower term, cast/rejected vote
    stepLeader           → replication, transfer, conf change, quorum
    stepCandidate        → vote tally, ignore TimeoutNow
    stepFollower         → drop forward, forget leader, TimeoutNow election
    handleAppendEntries  → rejected MsgApp debug
    handleSnapshot       → restored/ignored snapshot
    restore              → fast-forward / restored / warnings
    maybeSendSnapshot    → sent/paused/unavailable debug
    appliedTo            → auto-leave joint config
    switchToConfig       → switched to configuration
    appendEntry          → uncommitted size warning
    tickElection/Heartbeat → error occurred debug
