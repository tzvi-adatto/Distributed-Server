package edu.yu.cs.com3800.stage4;

import java.net.InetSocketAddress;
import java.util.*;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;
import edu.yu.cs.com3800.*;
import edu.yu.cs.com3800.Message.MessageType;

public class RoundRobinLeader implements Runnable{
	//leader listens on whatever port, and then when it gets something, it sends it to the worker on the top queue, removes the worker from the front of the queue (add them back to the end? or only once they finish their previous work?)

	/*
	Within the RoundRobinLeader, each client request must be fulfilled by connecting, synchronously over TCP, to a
worker node, sending the worker the request, and waiting for its reply. Because it is totally unacceptable for our
cluster to only handle one request at a time (no point in having a cluster if you do one request at a time!), therefore
for each client request the RoundRobinLeader must use a separate thread that will communicate synchronously with
the worker and then send the worker’s response back to the gateway. I strongly recommend that you use a thread
pool to run and manage these threads, with the size of the pool being some very small multiple of the number of
cores you have in your machine. Otherwise, you could overwhelm your machine with too many threads and it will
grind to a snail’s pace. (This is also useful in avoiding one type/aspect of a DOS attack by a malicious client.) */
	

	private final Logger logger;
	private final LinkedBlockingQueue<Message> incomingMessages;
	private final LinkedBlockingQueue<Message> outgoingMessages;
	private final PeerServer server;
	private final long id;
	private final InetSocketAddress address;
	private final Map<Long,InetSocketAddress> peerIDtoAddress;
	private final Map<Long, InetSocketAddress> requestIDtoClientAddress;
	private List<Long> queueOfWorkers;
	private long requestID;

	public RoundRobinLeader(Logger logger, LinkedBlockingQueue<Message> incomingMessages, LinkedBlockingQueue<Message> outgoingMessages, PeerServer server, Map<Long,InetSocketAddress> peerIDtoAddress){
		this.logger = logger;

		this.incomingMessages = incomingMessages;
		this.outgoingMessages = outgoingMessages;

		this.server = server;
		this.id = this.server.getServerId();
		this.address = this.server.getAddress();

		this.peerIDtoAddress = peerIDtoAddress;
		this.requestIDtoClientAddress = new HashMap<>();

		this.queueOfWorkers = new ArrayList<>();//TODO make sure to remove dead peers
		for(Long id: peerIDtoAddress.keySet()){
			queueOfWorkers.add(id);
		}
		requestID = 0;
	}

	@Override
	public void run() {//TODO change to tcp
		Thread.currentThread().setName("JavaRunnerFollower-" + id);
		int i = 0;
		while(!Thread.currentThread().isInterrupted()){
			Message m;
			try{
				m = incomingMessages.take();
			}catch(InterruptedException e){
				logger.severe("Leading Server " + this.id + " was interrupted while waiting to take a message from its incoming queue.");
				Thread.currentThread().interrupt();
				return;
			}

			if(m.getMessageType() == MessageType.WORK){

				InetSocketAddress workerAddress = peerIDtoAddress.get(queueOfWorkers.get(i%queueOfWorkers.size()));

				InetSocketAddress clientAddress = new InetSocketAddress(m.getSenderHost(), m.getSenderPort());

				requestIDtoClientAddress.put(requestID, clientAddress);

				boolean done = false;
				while(!done){
					done = outgoingMessages.offer(
						new Message(MessageType.WORK,
							m.getMessageContents(),
							this.address.getHostString(),
							this.address.getPort(),
								workerAddress.getHostString(),
								workerAddress.getPort(),
								requestID++)
					);
				}
				i++;
			}else if(m.getMessageType() == MessageType.COMPLETED_WORK){

				long receivedRequestID = m.getRequestID();
				InetSocketAddress clientAddress = requestIDtoClientAddress.get(receivedRequestID);
				boolean done = false;
				while(!done){
					done = outgoingMessages.offer(
						new Message(m.getMessageType(),
						 m.getMessageContents(),
						  this.address.getHostString(),
						   this.address.getPort(),
						    clientAddress.getHostString(),
							 clientAddress.getPort(),
							  receivedRequestID,
							   m.getErrorOccurred())
					);
				}

			}else{
				boolean done = false;
				while(!done){
					done = incomingMessages.offer(m);
				}
			}
		}
	}
}
