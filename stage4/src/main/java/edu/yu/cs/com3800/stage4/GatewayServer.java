package edu.yu.cs.com3800.stage4;

import java.io.*;
import java.net.*;
import java.nio.charset.*;
import java.nio.file.*;
import java.util.concurrent.*;
import java.util.logging.*;

import com.sun.net.httpserver.*;

import edu.yu.cs.com3800.LoggingServer;
import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.UDPMessageReceiver;
import edu.yu.cs.com3800.Util;



public class GatewayServer extends Thread implements LoggingServer{

//Maintain a map of request body hash codes to responses. The map must be accessible by all your instances of HttpHandler and thread safe (ie concurrent hash map)
//add header of cached response being true or false
	private final GatewayPeerServerImpl GatewayPeer;
	private final ConcurrentHashMap<String, Message> cache;
	private final HttpServer httpServer;
	private final ExecutorService exec;
	private final Logger logger;
	ServerSocket servSock;


	public GatewayServer(int httpPort, int peerPort, long peerEpoch, Long serverID,
ConcurrentHashMap<Long, InetSocketAddress> peerIDtoAddress, int numberOfObservers) throws
IOException{
		super("GatewayServer");
		if(httpPort<= 0){
			throw new IllegalArgumentException("Http Port must be greater than 0");
		}
		if(peerPort<= 0){
			throw new IllegalArgumentException("Peer port must be greater than 0");
		}
		if(peerIDtoAddress == null){
			throw new IllegalArgumentException("Peer ID to Address can't be null");
		}

		exec = Executors.newWorkStealingPool();
		httpServer = HttpServer.create(new InetSocketAddress(httpPort), 0);
		httpServer.createContext("/compileandrun", new Handler());
		httpServer.setExecutor(exec);
		
		GatewayPeer = new GatewayPeerServerImpl(httpPort, peerEpoch, serverID, peerIDtoAddress, serverID, numberOfObservers);

		this.cache = new ConcurrentHashMap<>();

		logger = initializeLogging(GatewayServer.class.getCanonicalName() + "-on-http-port-" + httpPort);
		logger.info("Starting Gateway logger");
	}

	public void run(){
		logger.fine("Starting Gateway server on port "+ httpServer.getAddress().getPort());
		httpServer.start();
	}

	public GatewayPeerServerImpl getPeerServer(){
		return this.GatewayPeer;
	}

	public void shutdown(){
		logger.info("Server is shutting down");
		httpServer.stop(2);
		exec.shutdown();             // no new tasks
		try {
			if (!exec.awaitTermination(2, TimeUnit.SECONDS)) {
				exec.shutdownNow();  // interrupts stuck handlers
			}
		} catch (InterruptedException e) {
			exec.shutdownNow();
			Thread.currentThread().interrupt();
		}
	}

	class Handler implements HttpHandler{
		@Override
		public void handle(HttpExchange exchange) throws IOException {
			try{
				logger.info("Got a HTTP message");
				if(!exchange.getRequestMethod().equals("POST")){
					logger.info("\tMessage wasn't POST");
					exchange.getResponseHeaders().add("Allow", "POST");
					exchange.sendResponseHeaders(405, -1);
				}else if(!exchange.getRequestHeaders().containsKey("Content-Type") ||
						!exchange.getRequestHeaders().getFirst("Content-Type").equals("text/x-java-source")){//It was a POST request, but does it have COntent-Type? and is COntent-Type = text/xjava etc? continue to handle
					exchange.sendResponseHeaders(400, -1);
					logger.info("\tContent-Type wasn't text/x-java-source");
				}else{//TODO put all repeat code in its own method.ca
					byte[] requestBody = exchange.getRequestBody().readAllBytes();
					String key = new String(requestBody, StandardCharsets.UTF_8); // key by content
					Message cached = cache.get(key);
					if(cached != null){
						byte[] cachedResponse = cached.getMessageContents();
						int code;
						if(!cached.getErrorOccurred()){//if there was no error
							code = 200;
						}else{
							code = 400;
						}
						exchange.getResponseHeaders().add("Cached-Response", "true");
						exchange.sendResponseHeaders(code, cachedResponse.length);
						OutputStream successfulOutputStream = exchange.getResponseBody();
						successfulOutputStream.write(cachedResponse);
						successfulOutputStream.close();
					}else{
						InetSocketAddress leaderAddress;
						leaderAddress = GatewayPeer.getCurrentLeaderAddress(10000);
						if(leaderAddress == null){
							leaderAddress = GatewayPeer.getCurrentLeaderAddress(10000);
							if(leaderAddress == null){
								exchange.sendResponseHeaders(503, -1);
								return;
							}
						}
						try(Socket leaderSock = new Socket();){
							leaderSock.connect(leaderAddress, 5000);
							leaderSock.setSoTimeout(30000);
							InputStream in= leaderSock.getInputStream(); //this is the stream from the leader socket
							OutputStream out = leaderSock.getOutputStream();//this is the stream to the leader socket
							out.write(requestBody);
							Message leaderResponse = new Message(Util.readMessageBytes(in));
							int code;
							if(!leaderResponse.getErrorOccurred()){
								code = 200;
							}else{
								code = 400;
							}
							Headers head = exchange.getResponseHeaders();
							head.add("Cached-Response", "false");
							exchange.sendResponseHeaders(code, leaderResponse.getMessageContents().length);
							OutputStream successfulOutputStream = exchange.getResponseBody();
							successfulOutputStream.write(leaderResponse.getMessageContents());//FIXME, Urgency:Low if this throws, then the catch will throw also
							successfulOutputStream.close();
							cache.put(key, leaderResponse);
						}catch(IOException e){
							logger.warning("Leader request failed: " + e);
							exchange.sendResponseHeaders(503, -1);
						}
					}		
				}
			}finally{
				exchange.close();
			}
		}
	}
}
