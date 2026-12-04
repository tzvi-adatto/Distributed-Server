package edu.yu.cs.com3800;

import java.io.IOException;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Broadcasts "I am the leader for term N" forever, while this server is the leader.
 *
 * <p>This class is given to you complete. What you must implement yourself is its
 * <em>lifecycle</em>: your {@code PeerServerImpl} starts one when it enters the
 * LEADING state and interrupts it whenever it leaves that state, exactly the way you
 * already start and stop {@code RoundRobinLeader} and {@code JavaRunnerFollower}. The
 * specification's rule still applies: <b>a server must not run threads that are not
 * relevant to its current role.</b></p>
 *
 * <h2>Why a leader has to keep talking</h2>
 * <p>{@code RaftLeaderElection.lookForLeader()} returns the moment the leader is known,
 * and then the election object is thrown away. But new listeners keep appearing:</p>
 * <ul>
 *   <li>a peer that started a few seconds after everyone else and missed the election;</li>
 *   <li>the Gateway, which is an OBSERVER and never votes, so nothing in the election
 *       itself was ever addressed to it;</li>
 *   <li>any node whose UDP datagrams happened to be dropped &mdash; UDP guarantees nothing.</li>
 * </ul>
 * <p>Because the leader repeats itself every {@link RaftLeaderElection#HEARTBEAT_INTERVAL}
 * milliseconds, every one of those nodes converges within one heartbeat interval without
 * having to ask anybody anything. In the ZooKeeper-style algorithm this project used
 * previously, a looking node had to send a message and a following node had to answer it
 * from inside {@code UDPMessageReceiver}; that reactive special case is now gone.</p>
 *
 * <h2>What this is NOT</h2>
 * <p>In real Raft, these heartbeats are also the failure detector: a follower that stops
 * hearing them starts an election. <b>In this project they are not.</b> Stage 5 detects
 * failure with gossip, and that remains the only failure detector. These heartbeats answer
 * exactly one question &mdash; "who is the leader, and for which term?" Keeping the two
 * mechanisms separate is deliberate: you should be able to say which component answers
 * "is node X alive?" and which answers "who leads?", and why those are different questions.</p>
 *
 * <h2>Cost</h2>
 * <p>One 29-byte payload per peer per 500&nbsp;ms. In an 8-node cluster that is roughly
 * 14 datagrams per second cluster-wide. Compare that to the Stage 5 gossiper's own traffic
 * before you worry about it.</p>
 */
public class LeaderHeartbeatSender extends Thread implements LoggingServer {

    private final PeerServer myPeerServer;
    private final long term;
    private final Logger logger;

    /**
     * @param server this server, which must currently be the leader
     * @param term   the term this server was elected in. A leader's term never changes
     *               while it is leading: if it ever learned of a higher term it would
     *               step down, leave LEADING, and this thread would be interrupted.
     */
    public LeaderHeartbeatSender(PeerServer server, long term) throws IOException {
        this.myPeerServer = server;
        this.term = term;
        this.logger = initializeLogging(
                LeaderHeartbeatSender.class.getCanonicalName() + "-for-server-" + server.getServerId());
        setDaemon(true);
        setName("LeaderHeartbeatSender-serverID-" + server.getServerId() + "-term-" + term);
    }

    public void shutdown() {
        interrupt();
    }

    @Override
    public void run() {
        this.logger.info("Server " + this.myPeerServer.getServerId()
                + ": starting to broadcast LEADER_HEARTBEAT for term " + this.term);
        while (!isInterrupted()) {
            try {
                RaftMessage beat = RaftMessage.heartbeat(
                        this.term,
                        this.myPeerServer.getServerId(),
                        this.myPeerServer.getPeerState());
                this.myPeerServer.sendBroadcast(Message.MessageType.ELECTION, beat.toBytes());
                this.logger.fine("Server " + this.myPeerServer.getServerId()
                        + ": broadcast " + beat);
                Thread.sleep(RaftLeaderElection.HEARTBEAT_INTERVAL);
            } catch (InterruptedException e) {
                interrupt();
            } catch (Exception e) {
                if (!isInterrupted()) {
                    this.logger.log(Level.WARNING, "failed to broadcast leader heartbeat", e);
                }
            }
        }
        this.logger.log(Level.WARNING, "Server " + this.myPeerServer.getServerId()
                + ": Exiting LeaderHeartbeatSender.run()");
    }
}
