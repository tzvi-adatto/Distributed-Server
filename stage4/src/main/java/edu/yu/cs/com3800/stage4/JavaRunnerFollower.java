package edu.yu.cs.com3800.stage4;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import java.util.logging.*;

import edu.yu.cs.com3800.*;
import edu.yu.cs.com3800.Message.MessageType;

public class JavaRunnerFollower implements Runnable{
	private final Logger logger;
	private final LinkedBlockingQueue<Message> incomingMessages;
	private final LinkedBlockingQueue<Message> outgoingMessages;
	private final PeerServer server;
	private final long id;
	private long requestID;//set to atomic i think, ask my goat
	private JavaRunner runner;
	private final InetSocketAddress UDPAddress;
	private final InetSocketAddress TCPAddress;


	public JavaRunnerFollower(Logger logger, LinkedBlockingQueue<Message> incomingMessages, LinkedBlockingQueue<Message> outgoingMessages, PeerServer server){//TODO change all this to TCP using the util class.
		this.logger = logger;
		this.incomingMessages = incomingMessages;//FIXME do i need to use this at all in this class?
		this.outgoingMessages = outgoingMessages;//FIXME do i need to use this at all in this class?
		this.server = server;
		this.id = server.getServerId();
		requestID = -1;
		try {
			runner = new JavaRunner();
		} catch (IOException e) {
			logger.log(Level.SEVERE, "Couldn't create JavaRunner for server " + id, e);
    		throw new IllegalStateException("JavaRunner creation failed", e);
		}
		UDPAddress = this.server.getAddress();
		TCPAddress = new InetSocketAddress(UDPAddress.getHostString(), UDPAddress.getPort()+2);
		Socket workerSocket = 
	}

	
	@Override
	public void run(){
		Thread.currentThread().setName("JavaRunnerFollower-" + id);
		while(!Thread.currentThread().isInterrupted()){
			Message m;
			try {

				m = incomingMessages.take();
			} catch (InterruptedException e) {
				logger.severe("Following server " + this.id + " was interrupted while trying to take from its incoming queue");
				return;
			}
			if(m.getMessageType() == MessageType.WORK){//TODO change all this to work with tcp instead of UDP
				requestID = m.getRequestID();
				byte[] contents = m.getMessageContents();
				//Because we received the work the headers et al must be okay
				String result = null;
				logger.info("\tCompiling and running request "+ m.getRequestID() +" on server " + this.id);
				try{
					result = runner.compileAndRun(new ByteArrayInputStream(contents));
					byte[] resultBytes = result.getBytes(StandardCharsets.UTF_8);
					InetSocketAddress leaderAddress = server.getPeerByID(this.server.getCurrentLeader().getProposedLeaderID());
					Message resultMessage = new Message(MessageType.COMPLETED_WORK, resultBytes, address.getHostString(), address.getPort(), leaderAddress.getHostString(), leaderAddress.getPort(), requestID, false);
					outgoingMessages.put(resultMessage);
					logger.info("\tCompile and Run Succeeded on server " + this.id);
				}catch(Exception exception){
					InetSocketAddress leaderAddress = server.getPeerByID(this.server.getCurrentLeader().getProposedLeaderID());
					ByteArrayOutputStream failureOutputStream = new ByteArrayOutputStream();
					failureOutputStream.writeBytes(exception.getMessage().getBytes(StandardCharsets.UTF_8));
					failureOutputStream.writeBytes("\n".getBytes(StandardCharsets.UTF_8));
					exception.printStackTrace(new PrintStream(failureOutputStream));
					Message resultMessage = new Message(MessageType.COMPLETED_WORK, failureOutputStream.toByteArray(), address.getHostString(), address.getPort(), leaderAddress.getHostString(), leaderAddress.getPort(), requestID, true);
					outgoingMessages.offer(resultMessage);//TODO should this be offer or something else like put or add? add a while not done loop here!! and all offers!
					logger.info("\tCompile and Run Failed on server " + this.id);
				}
			}else{
				incomingMessages.offer(m);
			}
		}//Once were interrupted
		return;
	}
}
