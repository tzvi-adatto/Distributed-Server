package edu.yu.cs.com3800.stage4;

import edu.yu.cs.com3800.*;
import edu.yu.cs.com3800.Message.MessageType;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.*;


public class PeerServerImpl extends Thread implements PeerServer, LoggingServer{
	private final InetSocketAddress udpAddress;
	private final InetSocketAddress tcpAddress;
	private final int udpPort;
	private final int tcpPort;
	private ServerState state;
	private volatile boolean shutdown;
	private LinkedBlockingQueue<Message> outgoingMessages;
	private LinkedBlockingQueue<Message> incomingMessages;
	private Long id;
	private long peerEpoch;
	private volatile Vote currentLeader;//Can be null
	private Map<Long,InetSocketAddress> peerIDtoAddress;
	private UDPMessageSender senderWorker;
	private UDPMessageReceiver receiverWorker;
	private final Logger logger;
	private final RaftLeaderElection rle;
	private final JavaRunnerFollower jrf;
	private final RoundRobinLeader rrl;
	private LeaderHeartbeatSender heartbeater;
	private Thread jrfThread;
	private Thread rrlThread;
	private final int numOfObservers;//TODO in regards to doing work, the only observer will the gateway, so dont send them work

	public PeerServerImpl(int udpPort, long peerEpoch, Long serverID, Map<Long, InetSocketAddress> peerIDtoAddress, Long gatewayID, int numberOfObservers) throws IOException{//tcp port = udpport +2
		setName("PeerServerImpl-" + serverID);
		this.udpPort = udpPort;
		this.tcpPort = this.udpPort+2;
		this.udpAddress = new InetSocketAddress("localhost", udpPort);
		this.tcpAddress = new InetSocketAddress("localhost", tcpPort);

		logger = initializeLogging(PeerServerImpl.class.getCanonicalName() + "-id-" + serverID +"-on-TCP-port-" + tcpPort);

		this.peerEpoch = peerEpoch;
		this.id = serverID;

		this.peerIDtoAddress = new ConcurrentHashMap<>(peerIDtoAddress);
		this.peerIDtoAddress.remove(this.id);//Defensively remove yourself always!!

		this.outgoingMessages = new LinkedBlockingQueue<>();
		this.incomingMessages = new LinkedBlockingQueue<>();
		this.setPeerState(ServerState.LOOKING);
		this.currentLeader = null;

		Logger RLELogger = initializeLogging(RaftLeaderElection.class.getCanonicalName() + "-on-" + serverID +"-on-UDP-port-" + udpPort);
		rle = new RaftLeaderElection(this, incomingMessages, RLELogger);//TODO fix the logger situation

		heartbeater = null;
		Logger JRFLogger = initializeLogging(JavaRunnerFollower.class.getCanonicalName() + "-on-" + serverID +"-on-TCP-port-" + tcpPort);
		Logger RRLLogger = initializeLogging(RoundRobinLeader.class.getCanonicalName() + "-on-" + serverID +"-on-TCP-port-" + tcpPort);
		jrf = new JavaRunnerFollower(JRFLogger, incomingMessages, outgoingMessages, this);
		rrl = new RoundRobinLeader(RRLLogger, incomingMessages, outgoingMessages, this, peerIDtoAddress);

		this.numOfObservers = numberOfObservers;
	}

	/**
	 * Return a STRICT MAJORITY of the cluster's voting members: every node including this one,
	 * minus the observers. Since peerIDtoAddress does not contain this server, remember to add
	 * one back before dividing. For 8 voting members the answer is 5, not 4.
	 *
	 * Why 4-of-8 is a real bug and not a rounding quibble: servers 1-4 could vote for candidate
	 * A while servers 5-8 vote for candidate B, both in the same term. Each would hold 4 votes,
	 * each would declare victory, and the cluster would have TWO LEADERS IN ONE TERM - a direct
	 * violation of Raft's Election Safety property. With a strict majority the two vote sets
	 * must overlap in at least one server, and that server only voted once.
	 */
	@Override
	public int getQuorumSize(){//I probably didn't need to fix the logic for observers, but I did anyway
		int serverAmt = this.peerIDtoAddress.size();
		if(getPeerState() != ServerState.OBSERVER){//if we are a regular server,
			serverAmt += 1;//add one for this server
			serverAmt -= numOfObservers;//subtract the amount of observers
		}else{
			serverAmt -= numOfObservers;
		}
		
		int quorumAmt = (int)Math.floor(serverAmt/2);
		quorumAmt += 1;
		return quorumAmt;
	}

	/**
	 * Advance this server's term. RaftLeaderElection calls this when it starts a new candidacy
	 * and when it steps down to a higher term. THE ELECTION MODULE OWNS THE TERM - do not
	 * increment it anywhere else, however tempting it is in stage 5.
	 */
	@Override
	public void setPeerEpoch(long newEpoch){
		this.peerEpoch = newEpoch;
	}

	@Override
	public void shutdown(){
		logger.info("Server "+ this.id + " is trying to shut down");//TODO close logger handlers
		for (Handler h : logger.getHandlers()) h.close();
		this.shutdown = true;
	}

	@Override
	public void run(){
		try {
			//step 1: create and run thread that sends broadcast messages
			this.senderWorker = new UDPMessageSender(outgoingMessages, udpPort);
			senderWorker.setDaemon(true);
			this.senderWorker.start();
			
			//step 2: create and run thread that listens for messages sent to this server
			this.receiverWorker = new UDPMessageReceiver(incomingMessages, udpAddress, udpPort, this);
			receiverWorker.setDaemon(true);
			this.receiverWorker.start();
			logger.info("Server "+ this.id + " started both of its UDP worker threads successfully");
		} catch (IOException e) {
			logger.severe("Could not start the UDPMessageReceiver");
			this.shutdown();
		}

		try{
			while (!this.shutdown){//step 3: main server loop
				switch (getPeerState()){
					case LOOKING:
						//start leader election, set leader to the election winner
						setCurrentLeader(rle.lookForLeader());
						break;
					case FOLLOWING:
						if(this.currentLeader == null){
							if(jrfThread != null){
								jrfThread.interrupt();
								try{
									jrfThread.join();
								}catch(InterruptedException e){
									logger.severe("Peer Server " + this.id + " got interrupted while trying to shut down it's java runner follower class");
									e.printStackTrace();
								}
							}
							
							setCurrentLeader(rle.lookForLeader());

							break;
						}//since the jrf thread is started, we just focus on our state and sit waiting for the other threads to do their thing.
						//listen for work, and when we get it, do it
						//try to receive a tcp message, if we do, put it on our incoming queue? and then the JRF thread will see it and take it.
						break;
					case OBSERVER://TODO add logic for observers
						// do nothing
						break;
					case LEADING:
						//assign work
						break;
				}
				
			}
		}catch (Exception e) {
		   logger.severe("Exited server loop. Big issue");
		   System.err.println(e);
		}finally {
			if (heartbeater != null) heartbeater.shutdown();
			stopThread(rrlThread);
			stopThread(jrfThread);
			if (senderWorker != null) senderWorker.shutdown();
			if (receiverWorker != null) receiverWorker.shutdown();
		}
	}

	@Override
	public void setCurrentLeader(Vote v) throws IOException {//TODO add logic for observers- never set state to following
		if(v == null){
			if(getPeerState() == ServerState.LEADING){
				heartbeater.shutdown();
				heartbeater = null;
				rrlThread.interrupt();
				try {
					rrlThread.join();
				} catch (InterruptedException e) {
					logger.severe("Peer Server " + this.id + " got interrupted while trying to shut down it's round robin leader class");
					e.printStackTrace();
				}
			}else if(getPeerState() == ServerState.FOLLOWING){
				if(jrfThread != null){
					jrfThread.interrupt();
					try {
						jrfThread.join();
					} catch (InterruptedException e) {
						// TODO Auto-generated catch block
						e.printStackTrace();
					}
				}
			}else if(getPeerState() == ServerState.OBSERVER){
				//do nothing.
				return;
			}
			this.state = ServerState.LOOKING;

		}else if(v.getProposedLeaderID() == this.id){
			if(getPeerState() == ServerState.OBSERVER){
				throw new IllegalStateException("Proposed leader is an Observer!");//TODO add a log to all my throws
			}
			heartbeater = new LeaderHeartbeatSender(this, this.getPeerEpoch());
			heartbeater.setName("Server-" + this.id + "'s leader hearbeat sender");
			heartbeater.setDaemon(true);
			heartbeater.start();
			logger.info("Starting leader heartbeat sender on server-"+ this.id);

			rrlThread = new Thread(rrl);
			rrlThread.setName("Server-" + this.id+ "'s' RoundRobinLeader");
			rrlThread.setDaemon(true);
			rrlThread.start();
			logger.info("Starting RoundRobinLeader on server-"+ this.id);

			logger.info("Server " + this.id + " is leading.");
			this.state = ServerState.LEADING;
		} else {
			if(getPeerState() == ServerState.OBSERVER){
				this.currentLeader = v;
				return;
			}
			this.state = ServerState.FOLLOWING;

			jrfThread = new Thread(jrf);
			jrfThread.setName("Server-" +this.id + "'s JRF thread");
			jrfThread.setDaemon(true);
			jrfThread.start();
			logger.info("Starting JavaRunnerFollower on server-"+ this.id);
		}
		this.currentLeader = v;
	}

	@Override
	public Vote getCurrentLeader() {
		return this.currentLeader;
	}

	@Override
	public void sendMessage(MessageType type, byte[] messageContents, InetSocketAddress target) throws IllegalArgumentException {//TODO observer should probably not be able to do this
		//TODO im assuming this is only used in the election.
		if(isPeerDead(target)){
			throw new IllegalArgumentException("Peer: " + target.toString() + " is dead");
		}
		Message msg = new Message(type, messageContents, this.udpAddress.getHostString(), this.udpPort, target.getHostString(), target.getPort());
		boolean done = false;
		while(!done){
			done = this.outgoingMessages.offer(msg);
		}
		
	}

	@Override
	public void sendBroadcast(MessageType type, byte[] messageContents) {//TODO observer should probably not be able to do this- tbh im not sure- could be they need to broadcast a who is leader request.
		for(InetSocketAddress peer : peerIDtoAddress.values()){
			sendMessage(type, messageContents, peer);
		}
	}

	@Override
	public ServerState getPeerState() {
		return this.state;
	}

	@Override
	public void setPeerState(ServerState newState) {
		this.state = newState;
	}

	@Override
	public Long getServerId() {
		return this.id;
	}

	@Override
	public long getPeerEpoch() {
		return this.peerEpoch;
	}

	@Override
	public InetSocketAddress getAddress() {//this returns the UDP address, to get the tcp address, just add 2 to the port
		return this.udpAddress;
	}

	@Override
	public int getUdpPort() {
		return this.udpPort;
	}

	@Override
	public InetSocketAddress getPeerByID(long peerId) {//TODO everytime this is called, make sure to check that the peer is still alive.
		return this.peerIDtoAddress.get(peerId);
	}

	@Override 
	public boolean isPeerDead(long peerID){//If peer is leader, then make sure to set current leader to null;
		if(peerID == this.id){
			return shutdown;
		}else{
			return PeerServer.super.isPeerDead(peerID);
		}
    }

	@Override 
	public boolean isPeerDead(InetSocketAddress address){
		if(address == this.udpAddress){
			return shutdown;
		}else{
			return PeerServer.super.isPeerDead(address);
		}
	}

	private void stopThread(Thread t) {
		if (t == null) return;
		t.interrupt();
		try {
			t.join(5000);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	//TODO override the isPeerDead methods and report failed peer. Also use stepdowntoterm?

}
