/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.example.aeron;

import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.cluster.codecs.EventCode;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;

import org.agrona.BitUtil;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.BusySpinIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.NoOpIdleStrategy;
import org.agrona.concurrent.SleepingIdleStrategy;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

// tag::client[]
public class BasicAuctionClusterClient implements EgressListener
// end::client[]
{
    private final MutableDirectBuffer actionBidBuffer = new ExpandableArrayBuffer();
    private final IdleStrategy idleStrategy = new SleepingIdleStrategy();
    private final long customerId;
    private final int numOfBids;
    private final int bidIntervalMs;

    private long nextCorrelationId = 0;
    private long lastBidSeen = 100;

    private static final int PORT_BASE = 9000;
    private static final int PORTS_PER_NODE = 100;
    private static final int ARCHIVE_CONTROL_PORT_OFFSET = 1;
    static final int CLIENT_FACING_PORT_OFFSET = 2;
    private static final int MEMBER_FACING_PORT_OFFSET = 3;
    private static final int LOG_PORT_OFFSET = 4;
    private static final int TRANSFER_PORT_OFFSET = 5;
    private static final int LOG_CONTROL_PORT_OFFSET = 6;
    private static final int REPLICATION_PORT_OFFSET = 7;
    private static final int TERM_LENGTH = 65536;


    static final int CORRELATION_ID_OFFSET = 0;
    static final int CUSTOMER_ID_OFFSET = CORRELATION_ID_OFFSET + BitUtil.SIZE_OF_LONG;
    static final int PRICE_OFFSET = CUSTOMER_ID_OFFSET + BitUtil.SIZE_OF_LONG;
    static final int BID_MESSAGE_LENGTH = PRICE_OFFSET + BitUtil.SIZE_OF_LONG;
    static final int BID_SUCCEEDED_OFFSET = BID_MESSAGE_LENGTH;
    static final int EGRESS_MESSAGE_LENGTH = BID_SUCCEEDED_OFFSET + BitUtil.SIZE_OF_BYTE;

    static final int SNAPSHOT_CUSTOMER_ID_OFFSET = 0;
    static final int SNAPSHOT_PRICE_OFFSET = SNAPSHOT_CUSTOMER_ID_OFFSET + BitUtil.SIZE_OF_LONG;
    static final int SNAPSHOT_MESSAGE_LENGTH = SNAPSHOT_PRICE_OFFSET + BitUtil.SIZE_OF_LONG;

    public AeronCluster aeronCluster;
    private static String egressIP;
    private static String directoryName;
    private static String ingressEndpoints;

    static int calculatePort(int nodeId, int offset) {
        return 9000 + nodeId * 100 + offset;
    }

    /**
     * Construct a new cluster client for the auction.
     *
     * @param customerId    for the client.
     * @param numOfBids     to make as a client.
     * @param bidIntervalMs between the bids.
     */
    public BasicAuctionClusterClient(final long customerId, final int numOfBids, final int bidIntervalMs) {
        this.customerId = customerId;
        this.numOfBids = numOfBids;
        this.bidIntervalMs = bidIntervalMs;
    }

    /**
     * {@inheritDoc}
     */
    // tag::response[]
    public void onMessage(
            final long clusterSessionId,
            final long timestamp,
            final DirectBuffer buffer,
            final int offset,
            final int length,
            final Header header) {
        final long correlationId = buffer.getLong(offset + CORRELATION_ID_OFFSET);
        final long customerId = buffer.getLong(offset + CUSTOMER_ID_OFFSET);
        final long currentPrice = buffer.getLong(offset + PRICE_OFFSET);
        final boolean bidSucceed = 0 != buffer.getByte(offset + BID_SUCCEEDED_OFFSET);

        lastBidSeen = currentPrice;

        printOutput(
                "SessionMessage(" + (clusterSessionId) + ", " + (System.nanoTime() - correlationId) + "," +
                        customerId + ", " + currentPrice + ", " + bidSucceed + ")");
    }

    /**
     * {@inheritDoc}
     */
    public void onSessionEvent(
            final long correlationId,
            final long clusterSessionId,
            final long leadershipTermId,
            final int leaderMemberId,
            final EventCode code,
            final String detail) {
        printOutput(
                "SessionEvent(" + correlationId + ", " + leadershipTermId + ", " +
                        leaderMemberId + ", " + code + ", " + detail + ")");
    }

    /**
     * {@inheritDoc}
     */
    public void onNewLeader(
            final long clusterSessionId,
            final long leadershipTermId,
            final int leaderMemberId,
            final String ingressEndpoints) {
        printOutput("NewLeader(" + clusterSessionId + ", " + leadershipTermId + ", " + leaderMemberId + ")");
    }
    // end::response[]


    public String bidInAuction2(int num) throws InterruptedException {
        int bidsLeftToSend = num;
        if (aeronCluster.isClosed()) {
            System.out.println("Opening cluster connection...");
            aeronCluster = createAeronCluster();
        }

        //Start sending bids
        printOutput("Starting to send " + bidsLeftToSend + " bids for customerId=" + customerId);
        long t1 = System.currentTimeMillis();
        for (int i = 0; i < bidsLeftToSend; i++) {

            final long price = lastBidSeen + ThreadLocalRandom.current().nextInt(10);
            final long correlationId = sendBid(aeronCluster, price);

            printOutput(
                    ">>Sent(" + (correlationId) + ", " + customerId + ", " + price + ") bidsRemaining=" +
                            --bidsLeftToSend);

        }
        long t2 = System.currentTimeMillis();
        printOutput("Finished sending bids in " + (t2 - t1) + "ms");
        idleStrategy.idle(aeronCluster.pollEgress());

        return "Bids sent successfully!";
    }

    // tag::publish[]
    private long sendBid(final AeronCluster aeronCluster, final long price) {
        final long correlationId = System.nanoTime(); //nextCorrelationId++;
        actionBidBuffer.putLong(CORRELATION_ID_OFFSET, correlationId);            // <1>
        actionBidBuffer.putLong(CUSTOMER_ID_OFFSET, customerId);
        actionBidBuffer.putLong(PRICE_OFFSET, price);

        long startTime = System.currentTimeMillis();
        idleStrategy.reset();
        while (aeronCluster.offer(actionBidBuffer, 0, BID_MESSAGE_LENGTH) < 0)    // <2>
        {
            idleStrategy.idle();                         // <3>
            //idleStrategy.idle(aeronCluster.pollEgress());                         // <3>
        }
        System.out.println("Bid sent in " + (System.currentTimeMillis() - startTime) + "ms");
        return correlationId;
    }
    // end::publish[]

    /**
     * Ingress endpoints generated from a list of hostnames.
     *
     * @param hostnames for the cluster members.
     * @return a formatted string of ingress endpoints for connecting to a cluster.
     */
    public static String ingressEndpoints(final List<String> hostnames) {
        final StringBuilder sb = new StringBuilder();
        for (int i = 0; i < hostnames.size(); i++) {
            sb.append(i).append('=');
            sb.append(hostnames.get(i)).append(':').append(
                    calculatePort(i, CLIENT_FACING_PORT_OFFSET));
            sb.append(',');
        }

        sb.setLength(sb.length() - 1);

        return sb.toString();
    }

    private static void printOutput(final String message) {
        System.out.println(message);
    }

    public static BasicAuctionClusterClient initialize() throws InterruptedException {
        final int customerId = 4; //Integer.parseInt(System.getProperty("aeron.cluster.tutorial.customerId"));       // <1>
        final int numOfBids = 10; //Integer.parseInt(System.getProperty("aeron.cluster.tutorial.numOfBids"));         // <2>
        final int bidIntervalMs = 100; //Integer.parseInt(System.getProperty("aeron.cluster.tutorial.bidIntervalMs")); // <3>

        egressIP = System.getenv("EGRESS_IP");
        System.setProperty("aeron.event.log", "all");
        System.setProperty("aeron.event.log", "admin,network,driver");

        final String[] hostnames = System.getenv("CLUSTER_ADDRESSES").split(",");
        Arrays.stream(hostnames).forEach(x -> System.out.println("Hostname: " + x));
//        final String[] hostnames = System.getProperty("aeron.cluster.tutorial.hostnames", "localhost,localhost,localhost").split(",");
        ingressEndpoints = ingressEndpoints(Arrays.asList(hostnames));


        final BasicAuctionClusterClient client = new BasicAuctionClusterClient(customerId, numOfBids, bidIntervalMs);

        // tag::connect[]

        MediaDriver mediaDriver = MediaDriver.launchEmbedded(new MediaDriver.Context()                      // <1>
                .threadingMode(ThreadingMode.DEDICATED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true)
                .termBufferSparseFile(false)
                .socketRcvbufLength(2 * 1024 * 1024)
                .socketSndbufLength(2 * 1024 * 1024)
                .conductorIdleStrategy(new BusySpinIdleStrategy())
                .receiverIdleStrategy(new NoOpIdleStrategy())
                .senderIdleStrategy(new NoOpIdleStrategy())
                .printConfigurationOnStart(true)
        );

        directoryName = mediaDriver.aeronDirectoryName(); // <2>
        client.aeronCluster = createAeronCluster();                                                        // <5>
        {
            Executors.newFixedThreadPool(1).submit(new Runnable() {
                @Override
                public void run() {
                    while (true) {
                        client.aeronCluster.pollEgress();
                    }
                }
            });

        }

        return client;
    }

    private static AeronCluster createAeronCluster() {

        return AeronCluster.connect(
                new AeronCluster.Context()
                        .egressListener(new BasicAuctionClusterClient(0, 0, 0))
                        .egressChannel("aeron:udp?endpoint=" + egressIP + ":0")
                        .aeronDirectoryName(directoryName)
                        .ingressChannel("aeron:udp")
                        .ingressEndpoints(ingressEndpoints));
    }
}
