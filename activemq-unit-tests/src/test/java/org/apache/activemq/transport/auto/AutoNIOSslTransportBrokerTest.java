/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.activemq.transport.auto;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.HandshakeCompletedEvent;
import javax.net.ssl.HandshakeCompletedListener;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.util.Wait;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        String uri = "auto+nio+ssl://localhost:0?soWriteTimeout=20000";
        uri = enabledProtocols != null ? uri + "&socket.enabledProtocols=" + enabledProtocols : uri;
        return new URI(uri);
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    public void testSslHandshakeRenegotiationTlsv12() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.2");
    }

    // Renegotiate the TLSv1.2 session before any protocol bytes are sent, so the
    // renegotiation has to be processed by the auto transport while it is still
    // detecting the protocol. It must complete instead of stalling the detection.
    public void testSslHandshakeRenegotiationDuringProtocolDetection() throws Exception {
        SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket(
                "localhost", connector.getConnectUri().getPort());
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());

            final CountDownLatch renegotiated = new CountDownLatch(1);
            socket.addHandshakeCompletedListener(new HandshakeCompletedListener() {
                @Override
                public void handshakeCompleted(HandshakeCompletedEvent event) {
                    renegotiated.countDown();
                }
            });

            // renegotiate before the protocol has been detected
            socket.startHandshake();

            // the broker sends nothing before the protocol is detected, so reading
            // only drives the renegotiation until the read times out
            socket.setSoTimeout(500);
            long expiry = System.currentTimeMillis() + 10000;
            while (renegotiated.getCount() > 0 && System.currentTimeMillis() < expiry) {
                try {
                    int read = socket.getInputStream().read();
                    fail("Unexpected read before the protocol was detected: " + read);
                } catch (SocketTimeoutException expected) {
                }
            }
            assertTrue("Renegotiation did not complete during protocol detection",
                    renegotiated.await(1, TimeUnit.SECONDS));

            // the protocol must still be detected after the renegotiation
            socket.setSoTimeout(30000);
            OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            wireFormat.marshal(wireFormat.getPreferedWireFormatInfo(), out);
            out.flush();

            assertProtocolDetected(socket);

            Object command = wireFormat.unmarshal(new DataInputStream(socket.getInputStream()));
            assertTrue(command instanceof WireFormatInfo);

            checkHandshakeStatusAdvances(socket);
        } finally {
            socket.close();
        }
    }

    // Start a TLSv1.2 renegotiation and send the first protocol bytes before the
    // client has read the response of the broker, so the protocol bytes arrive
    // while the renegotiation is still in progress
    public void testSslHandshakeRenegotiationInProgressDuringProtocolDetection() throws Exception {
        SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket(
                "localhost", connector.getConnectUri().getPort());
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.setSoTimeout(30000);
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());

            // renegotiate before the protocol has been detected
            socket.startHandshake();

            // give some time for the handshake updates
            Thread.sleep(100);

            // send the OpenWire WireFormatInfo so the protocol can be detected
            OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            wireFormat.marshal(wireFormat.getPreferedWireFormatInfo(), out);
            out.flush();

            assertProtocolDetected(socket);

            // reading the broker WireFormatInfo lets the client continue the renegotiation
            Object command = wireFormat.unmarshal(new DataInputStream(socket.getInputStream()));
            assertTrue(command instanceof WireFormatInfo);

            // give some time for the handshake updates
            Thread.sleep(100);

            // the detected transport must process the rest of the renegotiation
            checkHandshakeStatusAdvances(socket);
        } finally {
            socket.close();
        }
    }

    private void assertProtocolDetected(SSLSocket socket) throws Exception {
        // the broker replaces the added connector with the started (managed) one
        final TransportConnector startedConnector = broker.getTransportConnectorByScheme(getBindURI().getScheme());
        final String localPort = Integer.toString(socket.getLocalPort());
        assertTrue("Protocol was not detected", Wait.waitFor(new Wait.Condition() {
            @Override
            public boolean isSatisified() throws Exception {
                for (TransportConnection connection : startedConnector.getConnections()) {
                    if (connection.getRemoteAddress().contains(localPort)) {
                        return true;
                    }
                }
                return false;
            }
        }, 10000, 10));
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }


}
