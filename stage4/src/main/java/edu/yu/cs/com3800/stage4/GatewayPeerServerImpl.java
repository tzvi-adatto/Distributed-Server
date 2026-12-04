package edu.yu.cs.com3800.stage4;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;

import edu.yu.cs.com3800.Vote;

public class GatewayPeerServerImpl extends PeerServerImpl{

	public GatewayPeerServerImpl(int udpPort, long peerEpoch, Long serverID,
			Map<Long, InetSocketAddress> peerIDtoAddress, Long gatewayID, int numberOfObservers) throws IOException {
		super(udpPort, peerEpoch, serverID, peerIDtoAddress, gatewayID, numberOfObservers);
		this.setPeerState(ServerState.OBSERVER);
	}

	public InetSocketAddress getCurrentLeaderAddress(long timeoutMs){//TODO should this be synchronized
		long deadline = System.currentTimeMillis() + timeoutMs;
		Vote leader;
		while((leader = getCurrentLeader()) == null){// if there is no leader available, sleep
			if (System.currentTimeMillis() >= deadline) return null;
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				return null;
			}
		}
		return super.getPeerByID(leader.getProposedLeaderID());
	}
}
