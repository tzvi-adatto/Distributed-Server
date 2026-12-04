package edu.yu.cs.com3800;

import java.io.IOException;
import java.net.*;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Level;
import java.util.logging.Logger;

public class UDPMessageReceiver extends Thread implements LoggingServer {
    private static final int MAXLENGTH = 4096;
    private final InetSocketAddress myAddress;
    private final int myPort;
    private LinkedBlockingQueue<Message> incomingMessages;
    private Logger logger;
    private PeerServer peerServer;

    public UDPMessageReceiver(LinkedBlockingQueue<Message> incomingMessages, InetSocketAddress myAddress, int myPort, PeerServer peerServer) throws IOException {
        this.incomingMessages = incomingMessages;
        this.myAddress = myAddress;
        this.myPort = myPort;
        this.logger = initializeLogging(UDPMessageReceiver.class.getCanonicalName() + "-on-port-" + this.myPort);
        this.setDaemon(true);
        this.peerServer = peerServer;
        setName("UDPMessageReceiver-port-" + this.myPort);
    }

    public void shutdown() {
        interrupt();
    }

    @Override
    public void run() {
        //create the socket
        DatagramSocket socket = null;
        try {
            //System.out.println("DEBUG: Creating receiving socket on " + this.myAddress.getPort());
            socket = new DatagramSocket(this.myAddress);
            socket.setSoTimeout(3000);
        }
        catch (Exception e) {
            this.logger.log(Level.SEVERE, "failed to create receiving socket on " + this.myAddress.getPort(), e);
            return;
        }
        //loop
        while (!this.isInterrupted()) {
            try {
                this.logger.fine("Waiting for packet");
                DatagramPacket packet = new DatagramPacket(new byte[MAXLENGTH], MAXLENGTH);
                socket.receive(packet); // Receive packet from a client
                Message received = new Message(packet.getData());
                InetSocketAddress sender = new InetSocketAddress(received.getSenderHost(), received.getSenderPort());
                //ignore messages from peers marked as dead.
                //Stage 5 assumes crash-stop failures: once we have buried a node, we never
                //again accept anything from it, on any protocol, of any message type.
                if (this.peerServer != null && this.peerServer.isPeerDead(sender)) {
                    this.logger.fine("UDP packet received from dead peer: " + sender.toString() + "; ignoring it.");
                    continue;
                }
                this.logger.fine("UDP packet received:\n" + received.toString());
                if (this.dropElectionMessage(received)) {
                    continue;
                }
                //use interrupt-safe version, i.e. offer
                boolean done = false;
                while (!done) {
                    done = this.incomingMessages.offer(received);
                }
            }
            catch (SocketTimeoutException ste) {
            }
            catch (Exception e) {
                if (!this.isInterrupted()) {
                    this.logger.log(Level.WARNING, "Exception caught while trying to receive UDP packet", e);
                }
            }
        }
        //cleanup
        if (socket != null) {
            socket.close();
        }
        this.logger.log(Level.SEVERE, "Exiting UDPMessageReceiver.run()");
    }

    /**
     * Drop election traffic that this server has no use for, so it does not pile up
     * in the incoming queue forever.
     *
     * <p>The leader broadcasts a LEADER_HEARTBEAT every
     * {@link RaftLeaderElection#HEARTBEAT_INTERVAL} milliseconds, to every peer, for as
     * long as it leads. A follower that is busy doing work is not reading ELECTION
     * messages off this queue, so without this filter those heartbeats would accumulate
     * without bound.</p>
     *
     * <p>The rule is: <b>a server that is not currently taking part in an election only
     * cares about election traffic from a term NEWER than its own.</b> Two consequences
     * worth understanding:</p>
     * <ul>
     *   <li>A message from a <b>higher</b> term is always let through, and it does more than
     *       that: it puts this server back into the election, via
     *       {@link PeerServer#stepDownToTerm(long)}. Queuing such a message without acting on
     *       it would not be enough. A server that has settled into FOLLOWING or LEADING is not
     *       reading election traffic, so the message would sit in the queue forever and the
     *       node that sent it would be stranded in a term nobody else will ever join. Read the
     *       comment on {@code stepDownToTerm} - the failure it describes is easy to produce and
     *       impossible to recover from.</li>
     *   <li>The Gateway is an OBSERVER and is never LOOKING, so it is treated as being in
     *       an election exactly while it has no leader. That is what lets it learn the new
     *       leader after a failover.</li>
     * </ul>
     *
     * <p>Note what is <em>not</em> here any more. This class used to contain
     * {@code sendLeader()} and {@code sendElectionReply()}: a following node had to notice
     * a LOOKING node's message and answer it with the current leader's identity. That was
     * election logic living inside a transport class. With Raft the leader announces itself
     * continuously, so a looking node simply waits rather than asking, and the special case
     * disappears.</p>
     */
    private boolean dropElectionMessage(Message received) {
        if (received.getMessageType() != Message.MessageType.ELECTION || this.peerServer == null) {
            return false;
        }
        RaftMessage rm;
        try {
            rm = RaftMessage.fromBytes(received.getMessageContents());
        }
        catch (IllegalArgumentException malformed) {
            return true;
        }
        PeerServer.ServerState state = this.peerServer.getPeerState();
        boolean inElection = (state == PeerServer.ServerState.LOOKING)
                || (state == PeerServer.ServerState.OBSERVER && this.peerServer.getCurrentLeader() == null);
        if (inElection) {
            //the election thread is reading this queue; let it apply the term rules itself
            return false;
        }
        if (rm.getTerm() <= this.peerServer.getPeerEpoch()) {
            //stale: a heartbeat or vote request from our own term or older, and we are not
            //electing. Dropping it is what keeps the queue from growing without bound.
            return true;
        }
        //A newer term, and we are not in an election. Rule 3 applies to a server in ANY role.
        this.logger.fine("election message from term " + rm.getTerm() + " > our term "
                + this.peerServer.getPeerEpoch() + "; stepping down and re-entering the election");
        this.peerServer.stepDownToTerm(rm.getTerm());
        //and queue it, so the election we have just re-entered can act on it
        return false;
    }
}