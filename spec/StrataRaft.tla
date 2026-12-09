----------------------------- MODULE StrataRaft -----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Servers,
    Values,
    Nil,
    MaxTerm,
    MaxLogLen

VARIABLES
    currentTerm,
    votedFor,
    log,
    role,
    commitIndex,
    matchIndex,
    leaderHeard,
    activeRead,
    electedLeaders,
    committed,
    readViolation

serverVars == <<currentTerm, votedFor, log, role, commitIndex>>
leaderVars == <<matchIndex, leaderHeard>>
ghostVars == <<electedLeaders, committed, readViolation>>
vars == <<serverVars, leaderVars, activeRead, ghostVars>>

BaseConfig == [voters |-> Servers, oldVoters |-> {}]
DefaultZero == [j \in Servers |-> 0]
NoRead == [kind |-> "none", leader |-> Nil, index |-> 0, startCommit |-> 0, acked |-> {}]

Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b

TermAt(l, idx) == IF idx = 0 THEN 0 ELSE l[idx].term
LastTerm(l) == IF Len(l) = 0 THEN 0 ELSE l[Len(l)].term

ConfigIndices(l) == {k \in 1..Len(l) : l[k].config}

LatestConfigIndex(l) ==
    IF ConfigIndices(l) = {} THEN 0
    ELSE CHOOSE k \in ConfigIndices(l) : \A j \in ConfigIndices(l) : k >= j

LatestConfig(l) ==
    LET k == LatestConfigIndex(l)
    IN IF k = 0 THEN BaseConfig
       ELSE [voters |-> l[k].voters, oldVoters |-> l[k].oldVoters]

Members(cfg) == cfg.voters \union cfg.oldVoters
Peers(i, cfg) == Members(cfg) \ {i}

Majority(group, has) ==
    2 * Cardinality(group \intersect has) > Cardinality(group)

Quorum(cfg, has) ==
    Majority(cfg.voters, has) /\ (cfg.oldVoters = {} \/ Majority(cfg.oldVoters, has))

MaxCommittedIndex ==
    IF committed = {} THEN 0
    ELSE CHOOSE k \in {c.index : c \in committed} :
        \A c \in committed : k >= c.index

MakeConfigEntry(t, v, ov) ==
    [term |-> t, config |-> TRUE, voters |-> v, oldVoters |-> ov, val |-> Nil]

MakeDataEntry(t, v) ==
    [term |-> t, config |-> FALSE, voters |-> {}, oldVoters |-> {}, val |-> v]

UpToDate(candLog, voterLog) ==
    \/ LastTerm(candLog) > LastTerm(voterLog)
    \/ (LastTerm(candLog) = LastTerm(voterLog) /\ Len(candLog) >= Len(voterLog))

LeaderAlive(j) == role[j] = "Leader" \/ leaderHeard[j]

CanGrantVote(cand, j, newTerm) ==
    /\ ~(newTerm > currentTerm[j] /\ LeaderAlive(j))
    /\ \/ newTerm > currentTerm[j]
       \/ (newTerm = currentTerm[j] /\ (votedFor[j] = Nil \/ votedFor[j] = cand))
    /\ UpToDate(log[cand], log[j])

ReadIsLinearizable(l, idx, startC, comm) ==
    /\ idx >= startC
    /\ \A k \in 1..idx : \E c \in comm : c.index = k /\ c.entry = l[k]

HasJointChange(l) ==
    \E k \in 1..Len(l) : l[k].config /\ l[k].oldVoters # {}

MatchingPrev(leaderLog, followerLog) ==
    LET matches == {k \in 0..Min(Len(leaderLog), Len(followerLog)) :
                        TermAt(leaderLog, k) = TermAt(followerLog, k)}
    IN CHOOSE k \in matches : \A m \in matches : k >= m

LogMatchesSuffix(l, prev, ents) ==
    /\ prev + Len(ents) <= Len(l)
    /\ \A k \in 1..Len(ents) : l[prev + k].term = ents[k].term

MergeLog(l, prev, ents) ==
    IF Len(ents) = 0 THEN l
    ELSE SubSeq(l, 1, prev) \o ents

AddCommitted(comm, l, oldCommit, newCommit, term) ==
    comm \union {[index |-> k, entry |-> l[k], commitTerm |-> term] :
        k \in {idx \in (oldCommit + 1)..newCommit :
            ~\E c \in comm : c.index = idx /\ c.entry = l[idx]}}

ClearReadIf(S) == IF activeRead.leader \in S THEN NoRead ELSE activeRead

Init ==
    /\ currentTerm = [s \in Servers |-> 0]
    /\ votedFor = [s \in Servers |-> Nil]
    /\ log = [s \in Servers |-> <<>>]
    /\ role = [s \in Servers |-> "Follower"]
    /\ commitIndex = [s \in Servers |-> 0]
    /\ matchIndex = [s \in Servers |-> DefaultZero]
    /\ leaderHeard = [s \in Servers |-> FALSE]
    /\ activeRead = NoRead
    /\ electedLeaders = [t \in 1..MaxTerm |-> {}]
    /\ committed = {}
    /\ readViolation = FALSE

ExpireLeaderStickiness(i) ==
    /\ role[i] # "Leader"
    /\ leaderHeard[i]
    /\ leaderHeard' = [leaderHeard EXCEPT ![i] = FALSE]
    /\ UNCHANGED <<serverVars, matchIndex, activeRead, ghostVars>>

\* Campaign rule: a server campaigns if it is in the latest config in its log (committed or not).
ElectLeader(i, voters) ==
    /\ role[i] # "Leader"
    /\ currentTerm[i] < MaxTerm
    /\ Len(log[i]) < MaxLogLen
    /\ LET cfg == LatestConfig(log[i])
           newTerm == currentTerm[i] + 1
       IN /\ i \in Members(cfg)
          /\ i \in voters
          /\ voters \subseteq Members(cfg)
          /\ Quorum(cfg, voters)
          /\ \A j \in voters \ {i} : CanGrantVote(i, j, newTerm)
          /\ LET bootstrap == LatestConfigIndex(log[i]) = 0
                 entry == IF bootstrap THEN MakeConfigEntry(newTerm, Servers, {})
                          ELSE MakeDataEntry(newTerm, Nil)
                 newLog == Append(log[i], entry)
                 stepped == {s \in voters : newTerm > currentTerm[s]} \union {i}
             IN /\ currentTerm' = [s \in Servers |-> IF s \in voters THEN newTerm ELSE currentTerm[s]]
                /\ votedFor' = [s \in Servers |-> IF s \in voters THEN i ELSE votedFor[s]]
                /\ role' = [s \in Servers |->
                       IF s = i THEN "Leader"
                       ELSE IF s \in voters /\ newTerm > currentTerm[s] THEN "Follower"
                       ELSE role[s]]
                /\ log' = [log EXCEPT ![i] = newLog]
                /\ matchIndex' = [s \in Servers |-> IF s \in stepped THEN DefaultZero ELSE matchIndex[s]]
                /\ leaderHeard' = [leaderHeard EXCEPT ![i] = FALSE]
                /\ activeRead' = ClearReadIf(stepped)
                /\ electedLeaders' = [electedLeaders EXCEPT ![newTerm] = @ \union {i}]
                /\ UNCHANGED <<commitIndex, committed, readViolation>>

\* Failed or split election: bumps candidate term and tests leader stickiness / vote denial on a peer.
SplitElection(i, j) ==
    /\ role[i] # "Leader"
    /\ currentTerm[i] < MaxTerm
    /\ i \in Members(LatestConfig(log[i]))
    /\ j \in Peers(i, LatestConfig(log[i]))
    /\ LET newTerm == currentTerm[i] + 1
           ignored == newTerm > currentTerm[j] /\ LeaderAlive(j)
           steppedUp == ~ignored /\ newTerm > currentTerm[j]
           grant == ~ignored /\ CanGrantVote(i, j, newTerm)
       IN /\ currentTerm' = [s \in Servers |->
                 IF s = i THEN newTerm
                 ELSE IF s = j /\ steppedUp THEN newTerm
                 ELSE currentTerm[s]]
          /\ votedFor' = [s \in Servers |->
                 IF s = i THEN i
                 ELSE IF s = j /\ grant THEN i
                 ELSE IF s = j /\ steppedUp THEN Nil
                 ELSE votedFor[s]]
          /\ role' = [s \in Servers |->
                 IF s = i THEN "Candidate"
                 ELSE IF s = j /\ steppedUp THEN "Follower"
                 ELSE role[s]]
          /\ leaderHeard' = [leaderHeard EXCEPT ![i] = FALSE]
          /\ matchIndex' = [s \in Servers |-> IF s = j /\ steppedUp THEN DefaultZero ELSE matchIndex[s]]
          /\ activeRead' = IF steppedUp THEN ClearReadIf({j}) ELSE activeRead
          /\ UNCHANGED <<log, commitIndex, ghostVars>>

ClientPropose(i, v) ==
    /\ role[i] = "Leader"
    /\ Len(log[i]) < MaxLogLen
    /\ log' = [log EXCEPT ![i] = Append(@, MakeDataEntry(currentTerm[i], v))]
    /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, leaderVars, activeRead, ghostVars>>

ChangeMembership(i, newVoters) ==
    /\ role[i] = "Leader"
    /\ Len(log[i]) < MaxLogLen
    /\ ~HasJointChange(log[i])
    /\ LET cfg == LatestConfig(log[i])
           cfgIdx == LatestConfigIndex(log[i])
       IN /\ cfg.oldVoters = {}
          /\ cfgIdx <= commitIndex[i]
          /\ newVoters # cfg.voters
          /\ log' = [log EXCEPT ![i] = Append(@, MakeConfigEntry(currentTerm[i], newVoters, cfg.voters))]
    /\ UNCHANGED <<currentTerm, votedFor, role, commitIndex, leaderVars, activeRead, ghostVars>>

AppendEntries(i, j) ==
    /\ role[i] = "Leader"
    /\ j \in Peers(i, LatestConfig(log[i]))
    /\ IF currentTerm[i] < currentTerm[j] THEN
           /\ currentTerm' = [currentTerm EXCEPT ![i] = currentTerm[j]]
           /\ votedFor' = [votedFor EXCEPT ![i] = Nil]
           /\ role' = [role EXCEPT ![i] = "Follower"]
           /\ matchIndex' = [matchIndex EXCEPT ![i] = DefaultZero]
           /\ activeRead' = ClearReadIf({i})
           /\ UNCHANGED <<log, commitIndex, leaderHeard, ghostVars>>
       ELSE
           LET steppedUp == currentTerm[i] > currentTerm[j]
               newTermJ == IF steppedUp THEN currentTerm[i] ELSE currentTerm[j]
               newVotedJ == IF steppedUp THEN Nil ELSE votedFor[j]
               prev == MatchingPrev(log[i], log[j])
               ents == IF prev < Len(log[i]) THEN SubSeq(log[i], prev + 1, Len(log[i])) ELSE <<>>
               newLogJ == IF LogMatchesSuffix(log[j], prev, ents) THEN log[j]
                          ELSE MergeLog(log[j], prev, ents)
               lastNew == prev + Len(ents)
               newCommitJ == Max(commitIndex[j], Min(commitIndex[i], lastNew))
               cfg == LatestConfig(log[i])
               isMyPendingRead == activeRead.leader = i /\ activeRead.kind = "pending"
               newAcked == IF isMyPendingRead THEN activeRead.acked \union {j} ELSE activeRead.acked
               confirmed == isMyPendingRead /\ Quorum(cfg, {i} \union newAcked)
               bad == confirmed /\ ~ReadIsLinearizable(log[i], activeRead.index, activeRead.startCommit, committed)
               readAfter1 == IF activeRead.leader = j \/ confirmed THEN NoRead
                             ELSE IF isMyPendingRead THEN [activeRead EXCEPT !.acked = newAcked]
                             ELSE activeRead
               newMi == Max(matchIndex[i][j], lastNew)
               miMap == [matchIndex[i] EXCEPT ![j] = newMi]
               commitCandidates == {k \in (commitIndex[i] + 1)..Len(log[i]) :
                   /\ log[i][k].term = currentTerm[i]
                   /\ Quorum(cfg, {i} \union {p \in Servers : miMap[p] >= k})}
               newCommitI == IF commitCandidates = {} THEN commitIndex[i]
                             ELSE CHOOSE k \in commitCandidates : \A idx \in commitCandidates : k >= idx
               allCommitted == IF newCommitI > commitIndex[i]
                               THEN AddCommitted(committed, log[i], commitIndex[i], newCommitI, currentTerm[i])
                               ELSE committed
               wakeRead == readAfter1.leader = i /\ readAfter1.kind = "waiting"
                           /\ newCommitI > 0 /\ TermAt(log[i], newCommitI) = currentTerm[i]
               readAfter2 == IF wakeRead
                             THEN [kind |-> "pending", leader |-> i, index |-> newCommitI, startCommit |-> readAfter1.startCommit, acked |-> {}]
                             ELSE readAfter1
               cfgIdx == LatestConfigIndex(log[i])
               appendFinalCfg == cfgIdx <= newCommitI /\ cfg.oldVoters # {} /\ Len(log[i]) < MaxLogLen
               stepDownI == cfgIdx <= newCommitI /\ cfg.oldVoters = {} /\ i \notin cfg.voters
               finalLogI == IF appendFinalCfg THEN Append(log[i], MakeConfigEntry(currentTerm[i], cfg.voters, {})) ELSE log[i]
               finalRead == IF stepDownI /\ readAfter2.leader = i THEN NoRead ELSE readAfter2
           IN /\ currentTerm' = [currentTerm EXCEPT ![j] = newTermJ]
              /\ votedFor' = [votedFor EXCEPT ![j] = newVotedJ]
              /\ role' = [s \in Servers |->
                     IF s = j THEN "Follower"
                     ELSE IF s = i /\ stepDownI THEN "Follower"
                     ELSE role[s]]
              /\ log' = [s \in Servers |->
                     IF s = i THEN finalLogI
                     ELSE IF s = j THEN newLogJ
                     ELSE log[s]]
              /\ commitIndex' = [s \in Servers |->
                     IF s = i THEN newCommitI
                     ELSE IF s = j THEN newCommitJ
                     ELSE commitIndex[s]]
              /\ matchIndex' = [s \in Servers |->
                     IF s = j THEN DefaultZero
                     ELSE IF s = i THEN (IF stepDownI THEN DefaultZero ELSE miMap)
                     ELSE matchIndex[s]]
              /\ leaderHeard' = [leaderHeard EXCEPT ![j] = TRUE]
              /\ activeRead' = finalRead
              /\ committed' = allCommitted
              /\ readViolation' = (readViolation \/ bad)
              /\ UNCHANGED electedLeaders

ClientRead(i) ==
    /\ role[i] = "Leader"
    /\ activeRead.kind = "none"
    /\ LET startC == MaxCommittedIndex
       IN IF commitIndex[i] > 0 /\ TermAt(log[i], commitIndex[i]) = currentTerm[i] THEN
              activeRead' = [kind |-> "pending", leader |-> i, index |-> commitIndex[i], startCommit |-> startC, acked |-> {}]
          ELSE
              activeRead' = [kind |-> "waiting", leader |-> i, index |-> 0, startCommit |-> startC, acked |-> {}]
    /\ UNCHANGED <<serverVars, leaderVars, ghostVars>>

CrashRestart(i) ==
    /\ role[i] # "Follower" \/ commitIndex[i] > 0 \/ leaderHeard[i]
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = 0]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = DefaultZero]
    /\ leaderHeard' = [leaderHeard EXCEPT ![i] = FALSE]
    /\ activeRead' = ClearReadIf({i})
    /\ UNCHANGED <<currentTerm, votedFor, log, ghostVars>>

Next ==
    \E i \in Servers :
        \/ ExpireLeaderStickiness(i)
        \/ ClientRead(i)
        \/ CrashRestart(i)
        \/ \E v \in Values : ClientPropose(i, v)
        \/ \E voters \in SUBSET Servers : ElectLeader(i, voters)
        \/ \E j \in Servers : SplitElection(i, j)
        \/ \E j \in Servers : AppendEntries(i, j)
        \/ \E newVoters \in {S \in SUBSET Servers : Cardinality(S) = 2} : ChangeMembership(i, newVoters)

Spec == Init /\ [][Next]_vars

ElectionSafety ==
    \A t \in 1..MaxTerm : Cardinality(electedLeaders[t]) <= 1

LogMatching ==
    \A i, j \in Servers :
        \A k \in 1..Min(Len(log[i]), Len(log[j])) :
            log[i][k].term = log[j][k].term =>
                \A idx \in 1..k : log[i][idx] = log[j][idx]

LeaderCompleteness ==
    \A i \in Servers :
        role[i] = "Leader" =>
            \A c \in committed :
                currentTerm[i] >= c.commitTerm =>
                    c.index <= Len(log[i]) /\ log[i][c.index] = c.entry

StateMachineSafety ==
    /\ \A a, b \in committed : a.index = b.index => a.entry = b.entry
    /\ \A i \in Servers :
        \A k \in 1..commitIndex[i] :
            \A c \in committed : c.index = k => log[i][k] = c.entry

ReadLinearizability == ~readViolation

Symmetry == Permutations(Servers)
=============================================================================
