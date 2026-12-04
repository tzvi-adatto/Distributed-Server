package edu.yu.cs.com3800;

import java.nio.ByteBuffer;

/**
 * A single message in the Raft leader-election protocol.
 *
 * <p>This class is given to you complete. You do not need to modify it, but you
 * DO need to understand every field, because the whole election protocol is
 * carried by these three message kinds and nothing else.</p>
 *
 * <p>All three kinds travel inside a {@link Message} whose type is
 * {@link Message.MessageType#ELECTION}. We do not add new values to
 * {@code Message.MessageType}; instead the {@link Kind} discriminator lives in
 * the first two bytes of the message <em>contents</em>. That keeps the network
 * framing in {@code Message} completely unchanged.</p>
 *
 * <h2>The three message kinds</h2>
 * <ul>
 *   <li><b>REQUEST_VOTE</b> &mdash; "I, {@code subjectID}, am a candidate for term
 *       {@code term}. Please vote for me." Sent by <em>broadcast</em> to every peer.</li>
 *   <li><b>VOTE_REPLY</b> &mdash; "I, {@code senderID}, do (or do not) grant my vote
 *       for term {@code term} to candidate {@code subjectID}." Sent by <em>unicast</em>
 *       back to the candidate only.</li>
 *   <li><b>LEADER_HEARTBEAT</b> &mdash; "I, {@code subjectID}, am the leader for term
 *       {@code term}." Broadcast repeatedly by the leader, forever, while it leads.
 *       This is how a node that joined late, restarted, or simply lost a datagram
 *       finds out who the leader is without having to ask anyone.</li>
 * </ul>
 *
 * <h2>Wire format &mdash; exactly {@value #BYTES} bytes</h2>
 * <pre>
 *   offset  size  field         type   meaning
 *   ------  ----  ------------  -----  ------------------------------------------
 *        0     2  kind          char   'R' REQUEST_VOTE, 'V' VOTE_REPLY,
 *                                      'H' LEADER_HEARTBEAT
 *        2     8  term          long   sender's currentTerm
 *       10     8  senderID      long   the server that put this datagram on the wire
 *       18     8  subjectID     long   REQUEST_VOTE: the candidate
 *                                      VOTE_REPLY:   who the vote is for
 *                                      HEARTBEAT:    the leader
 *       26     2  senderState   char   PeerServer.ServerState.getChar()
 *       28     1  voteGranted   byte   VOTE_REPLY only: 1 granted, 0 denied
 * </pre>
 *
 * <p>For comparison, the ElectionNotification this class replaces was 26 bytes.
 * The UDP receive buffer is 4096 bytes, so size is not a concern.</p>
 *
 * <h2>Why senderState is on the wire</h2>
 * <p>An OBSERVER (the Gateway) is a Raft <em>learner</em>: it receives the whole
 * protocol but it is never a candidate and its vote is never counted. Carrying the
 * sender's state lets every receiver enforce that rule locally, without having to
 * know in advance which node IDs are observers.</p>
 */
public class RaftMessage {

    /** Number of bytes this message occupies on the wire. */
    public static final int BYTES = 29;

    public enum Kind {
        REQUEST_VOTE, VOTE_REPLY, LEADER_HEARTBEAT;

        public char getChar() {
            switch (this) {
                case REQUEST_VOTE:     return 'R';
                case VOTE_REPLY:       return 'V';
                case LEADER_HEARTBEAT: return 'H';
            }
            return 'z';
        }

        public static Kind getKind(char c) {
            switch (c) {
                case 'R': return REQUEST_VOTE;
                case 'V': return VOTE_REPLY;
                case 'H': return LEADER_HEARTBEAT;
            }
            return null;
        }
    }

    private final Kind kind;
    private final long term;
    private final long senderID;
    private final long subjectID;
    private final PeerServer.ServerState senderState;
    private final boolean voteGranted;

    public RaftMessage(Kind kind, long term, long senderID, long subjectID,
                       PeerServer.ServerState senderState, boolean voteGranted) {
        this.kind = kind;
        this.term = term;
        this.senderID = senderID;
        this.subjectID = subjectID;
        this.senderState = senderState;
        this.voteGranted = voteGranted;
    }

    /** "I am a candidate for this term; vote for me." Broadcast to all peers. */
    public static RaftMessage requestVote(long term, long candidateID,
                                          PeerServer.ServerState senderState) {
        return new RaftMessage(Kind.REQUEST_VOTE, term, candidateID, candidateID, senderState, false);
    }

    /** "Here is my answer to your vote request." Unicast back to the candidate. */
    public static RaftMessage voteReply(long term, long voterID, long candidateID,
                                        PeerServer.ServerState senderState, boolean granted) {
        return new RaftMessage(Kind.VOTE_REPLY, term, voterID, candidateID, senderState, granted);
    }

    /** "I am the leader for this term." Broadcast by the leader every HEARTBEAT_INTERVAL ms. */
    public static RaftMessage heartbeat(long term, long leaderID,
                                        PeerServer.ServerState senderState) {
        return new RaftMessage(Kind.LEADER_HEARTBEAT, term, leaderID, leaderID, senderState, false);
    }

    public Kind getKind()                          { return this.kind; }
    public long getTerm()                          { return this.term; }
    public long getSenderID()                      { return this.senderID; }
    public long getSubjectID()                     { return this.subjectID; }
    public PeerServer.ServerState getSenderState() { return this.senderState; }
    public boolean isVoteGranted()                 { return this.voteGranted; }

    /** Serialize into the {@value #BYTES}-byte layout documented above. */
    public byte[] toBytes() {
        byte[] bytes = new byte[BYTES];
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        buffer.clear();
        buffer.putChar(this.kind.getChar());
        buffer.putLong(this.term);
        buffer.putLong(this.senderID);
        buffer.putLong(this.subjectID);
        buffer.putChar(this.senderState == null ? 'z' : this.senderState.getChar());
        buffer.put(this.voteGranted ? (byte) 1 : (byte) 0);
        return bytes;
    }

    /** Deserialize from the {@value #BYTES}-byte layout documented above. */
    public static RaftMessage fromBytes(byte[] bytes) {
        if (bytes == null || bytes.length < BYTES) {
            throw new IllegalArgumentException(
                    "a RaftMessage is " + BYTES + " bytes; got " + (bytes == null ? 0 : bytes.length));
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        Kind kind = Kind.getKind(buffer.getChar());
        long term = buffer.getLong();
        long senderID = buffer.getLong();
        long subjectID = buffer.getLong();
        PeerServer.ServerState state = PeerServer.ServerState.getServerState(buffer.getChar());
        boolean granted = buffer.get() == (byte) 1;
        return new RaftMessage(kind, term, senderID, subjectID, state, granted);
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof RaftMessage)) {
            return false;
        }
        RaftMessage o = (RaftMessage) other;
        return this.kind == o.kind
                && this.term == o.term
                && this.senderID == o.senderID
                && this.subjectID == o.subjectID
                && this.senderState == o.senderState
                && this.voteGranted == o.voteGranted;
    }

    @Override
    public int hashCode() {
        return (int) (this.term * 31 + this.senderID * 7 + this.subjectID);
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        b.append(this.kind == null ? "UNKNOWN" : this.kind.name());
        b.append(" term=").append(this.term);
        b.append(" from=").append(this.senderID);
        b.append(" (").append(this.senderState == null ? "?" : this.senderState.name()).append(")");
        switch (this.kind == null ? Kind.REQUEST_VOTE : this.kind) {
            case REQUEST_VOTE:
                b.append(" candidate=").append(this.subjectID);
                break;
            case VOTE_REPLY:
                b.append(" votedFor=").append(this.subjectID);
                b.append(" granted=").append(this.voteGranted);
                break;
            case LEADER_HEARTBEAT:
                b.append(" leader=").append(this.subjectID);
                break;
        }
        return b.toString();
    }
}
