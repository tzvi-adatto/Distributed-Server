package edu.yu.cs.com3800;

import java.io.IOException;
import java.net.InetSocketAddress;

public interface PeerServer{

    void shutdown();

    /**
     * Record who the leader is. Passing {@code null} <b>clears</b> the current leader, which is
     * what you want when an election is abandoned, when the leader is declared dead, or when a
     * newer term makes everything you believed about leadership out of date.
     */
    void setCurrentLeader(Vote v) throws IOException;

    Vote getCurrentLeader();

    void sendMessage(Message.MessageType type, byte[] messageContents, InetSocketAddress target) throws IllegalArgumentException;

    void sendBroadcast(Message.MessageType type, byte[] messageContents);

    ServerState getPeerState();

    void setPeerState(ServerState newState);

    Long getServerId();

    /**
     * @return this server's current Raft term. (The field is still called the "peer epoch"
     * for historical reasons; in Raft it is <b>currentTerm</b> and it means exactly what
     * the Raft paper says it means.)
     */
    long getPeerEpoch();

    /**
     * Advance this server's term.
     *
     * <p>Called by {@link RaftLeaderElection} whenever the term changes: when this server
     * starts a new candidacy, and when it steps down after seeing a higher term.</p>
     *
     * <p><b>The election module owns the term. Do not increment it by hand anywhere else.</b>
     * In Stage 5 it is tempting to bump the epoch yourself when you notice the leader has
     * died. Don't: {@code startElection()} already does it, at the right moment, exactly
     * once. Two places incrementing the same counter is how you end up skipping terms or,
     * worse, reusing one.</p>
     */
    void setPeerEpoch(long newEpoch);

    InetSocketAddress getAddress();

    int getUdpPort();

    InetSocketAddress getPeerByID(long peerId);

    /**
     * @return the number of votes required to win an election: a <b>strict majority of the
     * cluster's voting members</b>.
     *
     * <p>Read that definition carefully, because it is easy to get wrong and the mistake is
     * invisible until it is catastrophic.</p>
     *
     * <ul>
     *   <li>"Voting members" means every node in the cluster <b>including this one</b>, minus
     *       the observers. The Gateway is an observer: it receives the election protocol messages but
     *       has no vote, so it must not be counted when computing the majority.</li>
     *   <li>The {@code peerIDtoAddress} map you are handed does <b>not</b> contain your own
     *       server, so remember to add one back before you divide.</li>
     *   <li>"Strict majority" means more than half. For 8 voting members the answer is
     *       <b>5</b>, not 4.</li>
     * </ul>
     */
    int getQuorumSize();

    default void reportFailedPeer(long peerID){
    }

    /**
     * Raft's Rule 3 - <b>step down on a higher term</b> - applied when this server is NOT
     * currently taking part in an election.
     *
     * <h2>Why this exists</h2>
     * <p>It is tempting to implement Rule 3 only inside {@code RaftLeaderElection}, since that
     * is where terms are compared. That leaves a hole, and the hole is a genuine liveness bug
     * rather than a theoretical one.</p>
     *
     * <p>Suppose the cluster elects a leader in term 5. One node's randomized election timer
     * fires a fraction of a second before the winner's first heartbeat reaches it. That node
     * increments to term 6, votes for itself, and broadcasts a RequestVote. Now consider its
     * position:</p>
     * <ul>
     *   <li>It <b>ignores the leader's heartbeats</b>, because they carry term 5 and Rule 4 says
     *       a message from an older term is stale.</li>
     *   <li>It <b>cannot win</b> its own election, because every other node has already settled
     *       into FOLLOWING or LEADING and stopped reading election traffic.</li>
     * </ul>
     * <p>It is stranded, permanently, and it never rejoins. The cluster keeps working - there is
     * still exactly one leader, so nothing is <i>unsafe</i> - but one node is lost for good, and
     * repeat that a few times and the cluster runs out of nodes.</p>
     *
     * <p>Real Raft has no such hole because a Raft server processes incoming RPCs in <b>every</b>
     * role, not only while campaigning. Rule 3 is listed in the paper's Figure 2 under "Rules for
     * Servers / All Servers" for exactly this reason. This method is where we honour that: adopt
     * the newer term, discard what we believed about leadership, and go back into the election.
     * The stranded node's RequestVote is then answered, it wins term 6, and the cluster
     * reconverges.</p>
     *
     * <p>An OBSERVER stays an OBSERVER - it is a learner and must never become a candidate - but
     * it too has to start listening again, because the leader it knew about belongs to a term
     * that is now history.</p>
     */
    default void stepDownToTerm(long newTerm){
        if (newTerm <= getPeerEpoch()) {
            return;
        }
        setPeerEpoch(newTerm);
        try {
            setCurrentLeader(null);
        }
        catch (IOException clearingTheLeaderDoesNoIO) {
            //unreachable: setCurrentLeader(null) only clears a field
        }
        //setPeerState is what wakes the main loop up and sends it back through the election.
        setPeerState(getPeerState() == ServerState.OBSERVER ? ServerState.OBSERVER : ServerState.LOOKING);
    }

    default boolean isPeerDead(long peerID){
        return false;
    }

    default boolean isPeerDead(InetSocketAddress address){
        return false;
    }

    enum ServerState {
        LOOKING, FOLLOWING, LEADING, OBSERVER;

        public char getChar() {
            switch (this) {
                case LOOKING:
                    return 'O';
                case LEADING:
                    return 'E';
                case FOLLOWING:
                    return 'F';
                case OBSERVER:
                    return 'B';
            }
            return 'z';
        }

        public static PeerServer.ServerState getServerState(char c) {
            switch (c) {
                case 'O':
                    return LOOKING;
                case 'E':
                    return LEADING;
                case 'F':
                    return FOLLOWING;
                case 'B':
                    return OBSERVER;
            }
            return null;
        }
    }
}
