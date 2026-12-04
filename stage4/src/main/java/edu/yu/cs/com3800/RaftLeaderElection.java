package edu.yu.cs.com3800;

import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

import edu.yu.cs.com3800.Message.MessageType;
import edu.yu.cs.com3800.PeerServer.ServerState;
import edu.yu.cs.com3800.RaftMessage.Kind;

/**
 * The leader-election half of the Raft consensus algorithm.
 *
 * <p>Reference: Diego Ongaro and John Ousterhout, <i>In Search of an Understandable
 * Consensus Algorithm</i>, USENIX ATC '14, section 5.2. https://raft.github.io/raft.pdf</p>
 *
 */
public class RaftLeaderElection {

    /** Lower bound of the randomized election timeout, in ms. Must be >> broadcast time. */
    public final static int ELECTION_TIMEOUT_MIN = 1500;

    /** Upper bound (exclusive) of the randomized election timeout, in ms. */
    public final static int ELECTION_TIMEOUT_MAX = 3000;

    /** How often a leader broadcasts LEADER_HEARTBEAT, in ms. Must be << ELECTION_TIMEOUT_MIN. */
    public final static int HEARTBEAT_INTERVAL = 500;

	private final PeerServer server;
	private final Logger logger;
	private final LinkedBlockingQueue<Message> mailbox;
	private long currentTerm;
	private final Random random;
	private volatile long electionTimer;
	private long votedFor;
	private RaftRole role;
	private final long serverID;
	private final HashSet<Long> uniqueVoters;

    /**
     * The role this server plays INSIDE the election protocol.
     *
     * <p>Keep this separate from {@link PeerServer.ServerState}. The cluster-wide state
     * (LOOKING / FOLLOWING / LEADING / OBSERVER) should be written exactly once, at the end of
     * the election, in {@code acceptElectionWinner}.</p>
     */
    public enum RaftRole {FOLLOWER, CANDIDATE, LEADER }

    public RaftLeaderElection(PeerServer server, LinkedBlockingQueue<Message> incomingMessages, Logger logger) {
		this.role = RaftRole.FOLLOWER;
		this.server = server;
		this.logger = logger;
		this.mailbox = incomingMessages;
		currentTerm = 0;
		random = new Random();
		electionTimer = 0;
		votedFor = -1;
		this.serverID = this.server.getServerId();
		uniqueVoters = new HashSet<>();
    }

    /**
     * Run the election to completion.
     *
     * <p>Blocks until this server knows who the leader is for some term. As a side effect, it
     * sets this server's ServerState to LEADING or FOLLOWING (an OBSERVER stays an OBSERVER)
     * and advances the server's term.</p>
     *
     * <p>Note that the logic sketched below does NOT cover every last details - it's just a rough outline.</p>
     *
     * @return Vote(leaderID, term), or null if the election was abandoned
     */
    public synchronized Vote lookForLeader() {//TODO ensure observer logic is correct
		long leaderID;
		long term;
		logger.log(Level.INFO, "Server "+ this.serverID + " is looking for a leader");
        try {
            //An OBSERVER cannot vote and cannot be elected, so it has nothing to send.
            //It just waits for a LEADER_HEARTBEAT and records the winner. Handle that first.
			if(this.server.getPeerState() == PeerServer.ServerState.OBSERVER){
				while(true){//TODO check if weve been interrupted and if we have return null and stop.
					RaftMessage RM = this.receiveRaftMessage(1000);
					if(RM.getKind() == Kind.LEADER_HEARTBEAT){
						currentTerm = RM.getTerm();
						long senderID = RM.getSenderID();
						logger.log(Level.INFO, "Server "+ this.serverID + " is an observer and received a leader heartbeat, and believes that " + senderID + " is leader for term " + currentTerm);
						return new Vote(senderID, currentTerm);
					}
				}
			}

            //Initialise the following:
                // currentTerm from the server's epoch
                // votedFor = none
                // role = FOLLOWER.
            //Then start the randomized election timer.
			currentTerm = server.getPeerEpoch();
			this.votedFor = -1;
			this.role = RaftRole.FOLLOWER;
			resetElectionTimer();

            while (true) {
                //Wait for an election message, but no longer than the time left on the timer.
				//TODO Should I check if the server is shutdown?
				
				
				RaftMessage raftMessage = this.receiveRaftMessage(electionTimer-System.currentTimeMillis());
				if(raftMessage != null){

					//If a message did arrive, apply Raft's universal rules BEFORE anything else:

					logger.log(Level.INFO, "Server "+ this.serverID + " received a Raft Message: " + raftMessage.toString());
					long peerTerm = raftMessage.getTerm();

					if(peerTerm > this.server.getPeerEpoch()){
						//...if its term is GREATER than yours, step down: adopt the term, clear
						//   votedFor, become a follower. Then keep processing the message.
						uniqueVoters.clear();
						stepDown(peerTerm);
						this.server.setCurrentLeader(null);
						logger.log(Level.INFO, "Server "+ this.serverID + " stepped down to term " + peerTerm);

					}else if(peerTerm < this.server.getPeerEpoch()){
						//...if its term is LESS than yours, it is stale: ignore it, but answer with
						// your current term so the sender can catch up.
						byte[] reply = new RaftMessage(Kind.VOTE_REPLY, this.server.getPeerEpoch(), this.serverID, raftMessage.getSenderID(), this.server.getPeerState(), false).toBytes();
						this.server.sendMessage(MessageType.ELECTION, reply, this.server.getPeerByID(raftMessage.getSenderID()));//TODO ensure that the peer is always alive, not just here, but also in other places.
						logger.log(Level.INFO, "Server "+ this.serverID + " received an out of date message.");
						continue;
					}

					//its in my term (could be i just got updated to this term but its chill)
					//For a message in your own term:
					//REQUEST_VOTE:     decide whether to grant your one vote for this term.
					//VOTE_REPLY:       if it is a granted vote for YOU and you are still a
					//                  candidate, record the voter. If you now hold a majority,
					//                  you are the leader: announce it and return.
					//LEADER_HEARTBEAT: somebody already won. Accept the leader and return.
					if(raftMessage.getKind() == Kind.VOTE_REPLY){
						
						Vote v = handleVoteReply(raftMessage);
						
						if(v != null){
							logger.log(Level.INFO, "Server "+ this.serverID + " has been elected and is broadcasting a heartbeat.");
							this.server.sendBroadcast(MessageType.ELECTION, RaftMessage.heartbeat(v.getPeerEpoch(), v.getProposedLeaderID(), ServerState.LEADING).toBytes());
							return v;
						}

					}else if(raftMessage.getKind() == Kind.REQUEST_VOTE){
						
						handleRequestVote(raftMessage);

					}else{//its a leader heartbeat
						uniqueVoters.clear();
						leaderID = raftMessage.getSenderID();
						term = raftMessage.getTerm();
						stepDown(term);
						logger.log(Level.INFO, "Server "+ this.serverID + " received a leader heartbeat, and is accepting the leader " + leaderID + " for term " + term);
						return acceptElectionWinner(leaderID, term);
					}
				}else{
					//If the timer expired with no message...
                    //...nobody is leading, so become a candidate for the NEXT term:
                    //   increment the term, vote for yourself, reset the timer with a FRESH
                    //   random value, and broadcast a REQUEST_VOTE.
					uniqueVoters.clear();
					logger.log(Level.INFO, "Server "+ this.serverID + " realized there is no leader, so is becoming a candidate and is broadcasting a request vote");
					this.server.setCurrentLeader(null);
					currentTerm++;
					this.server.setPeerEpoch(currentTerm);
					this.role = RaftRole.CANDIDATE;
					votedFor = this.serverID;
					uniqueVoters.add(serverID);//BEcause i dont receive my own broadcasts
					resetElectionTimer();
					this.server.sendBroadcast(MessageType.ELECTION, RaftMessage.requestVote(currentTerm, this.serverID, ServerState.FOLLOWING).toBytes());
				}
            }
        }catch (Exception e) {
            this.logger.log(Level.SEVERE, "Exception occurred during election; election cancelled", e);
        }
        return null;
    }

    /**
     * Decide whether to grant this server's one vote for the current term.
     *
     * <p>Grant it only if you have not already voted this term. Re-granting to the SAME
     * candidate is safe, and is what makes this idempotent when UDP delivers the same datagram
     * twice; granting to a DIFFERENT candidate in the same term breaks Election Safety.</p>
     *
     * <p>Never answer a vote request from an OBSERVER (they do not run for
     * leader), and never talk to a peer you have already marked dead.</p>
     *
     * <p>Granting a vote should also reset your election timer - having just endorsed someone,
     * do not immediately run against them.</p>
     */
    private void handleRequestVote(RaftMessage m) {//TODO ensure observer logic is correct
		logger.log(Level.INFO, "Server "+ this.serverID + " is responding to a vote request");
		long id = m.getSenderID();
		ServerState senderState = m.getSenderState();
		if((votedFor == -1 || votedFor == id) && senderState != ServerState.OBSERVER && !this.server.isPeerDead(this.server.getPeerByID(id)) && this.role != RaftRole.CANDIDATE && this.role != RaftRole.LEADER && m.getTerm() == this.currentTerm){
			votedFor = id;
			this.server.sendMessage(MessageType.ELECTION,
				 RaftMessage.voteReply(this.currentTerm, 
					this.serverID, id, senderState, true).toBytes(), this.server.getPeerByID(id));
			resetElectionTimer();
			logger.log(Level.INFO, "Server "+ this.serverID + " gave its vote to server " + id);
			resetElectionTimer();
		}else{
			this.server.sendMessage(MessageType.ELECTION, RaftMessage.voteReply(this.currentTerm, this.serverID, id, senderState, false).toBytes(), this.server.getPeerByID(id));
			logger.log(Level.INFO, "Server "+ this.serverID + " didn't vote for server " + id);
		}
    }

    /**
     * Tally a vote cast for this candidate and check whether it wins the election.
     *
     * <p>Track the voters in a {@link Set} keyed by voter ID, <b>not</b> an int counter. That is
     * not a style preference. UDP can deliver the same datagram twice, and in some
     * configurations a server's peer map contains itself so a broadcast comes back to the
     * sender. A simple counter would double-count either of those and could manufacture a majority
     * that does not exist. A set makes the tally idempotent.</p>
     *
     * <p>Discard replies that are not granted, that are votes for somebody else, or that come
     * from an OBSERVER.</p>
     */
    private Vote handleVoteReply(RaftMessage m) {//TODO ensure observer logic is correct
		if(m.getKind() == Kind.VOTE_REPLY && m.isVoteGranted() == true && m.getSubjectID() == this.serverID && m.getSenderState() != ServerState.OBSERVER && m.getTerm() == this.currentTerm && this.role == RaftRole.CANDIDATE){

			logger.log(Level.INFO, "Server "+ this.serverID + " is handling a valid vote reply");
			
			uniqueVoters.add(m.getSenderID());
			if(uniqueVoters.size() >= this.server.getQuorumSize()){
				StringBuilder sb = new StringBuilder();
				for(Long id: uniqueVoters){
					sb.append("\n" + id);
				}
				logger.log(Level.INFO, "Server "+ this.serverID + " is now leading, and was voted for by servers: "+ sb.toString());
				this.role = RaftRole.LEADER;
				return acceptElectionWinner(this.serverID, m.getTerm());
			}
		}
		return null;
    }

    /**
     * Adopt a higher term: clear votedFor, revert to FOLLOWER, and tell the PeerServer via
     * {@link PeerServer#setPeerEpoch(long)}. The election module owns the term - do not
     * increment it anywhere else in your code.
     */
    private void stepDown(long newTerm) {//TODO ensure observer logic is correct
		uniqueVoters.clear();
		currentTerm = newTerm;
		if(this.server.getPeerState() != ServerState.OBSERVER){
			this.role = RaftRole.FOLLOWER;
		}
		this.server.setPeerEpoch(newTerm);
		this.votedFor = -1;
		mailbox.removeIf(msg -> (msg.getMessageType() == MessageType.ELECTION && RaftMessage.fromBytes(msg.getMessageContents()).getKind() == Kind.VOTE_REPLY));
    }

    /**
     * Record the winner: set the term, set this server's state to LEADING or FOLLOWING
     * (leave an OBSERVER as an OBSERVER), clear the election traffic out of the incoming
     * queue, and return the Vote.
     *
     * <p>When you clear the queue, remove ONLY the ELECTION messages. Calling
     * {@code incomingMessages.clear()} would also throw away queued client work and gossip
     * that belong to other threads.</p>
     */
    private Vote acceptElectionWinner(long leaderID, long term) {//TODO ensure observer logic is correct
		if(this.server.getPeerState() != ServerState.OBSERVER){
			if(this.serverID == leaderID || this.role == RaftRole.LEADER){
				this.server.setPeerState(ServerState.LEADING);
			}else{
				this.server.setPeerState(ServerState.FOLLOWING);
			}
		}
		this.currentTerm = term;
		server.setPeerEpoch(term);
		mailbox.removeIf(msg -> msg.getMessageType() == MessageType.ELECTION);
		return new Vote(leaderID, term);
    }

    /**
     * Take the next ELECTION message off the shared incoming queue, waiting no longer than
     * the given timeout in total (including any internal retries - do not restart the clock).
     *
     * <p>This queue is shared with the rest of the server. WORK, COMPLETED_WORK and
     * NEW_LEADER_GETTING_LAST_WORK belong to other threads: if the election thread swallows one,
     * a client request disappears. <b>Put back anything that is not yours.</b> GOSSIP is the one
     * exception - heartbeat counters are soft state that is re-broadcast every gossip interval,
     * and the Gossiper is stopped while a node is LOOKING, so there is nobody to hand them to.</p>
     */
    private RaftMessage receiveRaftMessage(long timeoutMillis) throws InterruptedException {//TODO ensure observer logic is correct
		Message m = null;
		try{
			m = mailbox.poll(timeoutMillis, TimeUnit.MILLISECONDS);
		}catch(InterruptedException e){
			logger.log(Level.SEVERE, "Server "+ this.serverID + " got interrupted while trying to receive a raft message", e);
			Thread.currentThread().interrupt();
			throw e;
		}
		if(m != null){
			if(m.getMessageType() == MessageType.ELECTION){
				return RaftMessage.fromBytes(m.getMessageContents());
			}else if(m.getMessageType() == MessageType.GOSSIP){
				//swallow it/do nothing
			}else{
				mailbox.add(m);//TODO run this on a loopso that we make sure it is added back in
			}
		}
		return null;
    }

    /** Reset the election timer to now + a FRESH random value in [MIN, MAX). */
    private void resetElectionTimer() {//TODO ensure observer logic is correct
		electionTimer = System.currentTimeMillis() + random.nextLong(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX);
    }
}
