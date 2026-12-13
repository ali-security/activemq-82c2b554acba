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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;

import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.StubConnection;
import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ConnectionInfo;
import org.apache.activemq.command.ConsumerInfo;
import org.apache.activemq.command.Message;
import org.apache.activemq.command.ProducerInfo;
import org.apache.activemq.command.SessionInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.transport.TransportFilter;
import org.apache.activemq.transport.nio.NIOSSLTransport;
import org.apache.activemq.transport.tcp.SslTransport;
import org.apache.activemq.transport.tcp.TcpTransport;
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
        String uri = super.getBindURI().toString() + "?soWriteTimeout=20000";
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

    public void testSslHandshakeRenegotiationTlsv13() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.3");
    }

    // Verify that a TLSv1.2 renegotiation started before any application data
    // is sent is handled while the auto transport is still detecting the protocol
    // (AutoInitNioSSLTransport) and the connection does not get stuck in NEED_TASK
    public void testSslHandshakeRenegotiationBeforeProtocolDetectionTlsv12() throws Exception {
        URI connectURI = connector.getServer().getConnectURI();
        SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket("localhost", connectURI.getPort());
        try {
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            socket.setSoTimeout(10000);
            socket.startHandshake();
            assertEquals("TLSv1.2", socket.getSession().getProtocol());

            // renegotiate before any data is sent so the broker is still detecting the protocol
            socket.startHandshake();

            OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            wireFormat.marshal(wireFormat.getPreferedWireFormatInfo(), out);
            out.flush();

            // The broker only answers with its WireFormatInfo once the renegotiation
            // has been processed and the protocol has been detected
            assertTrue(socket.getInputStream().read() != -1);
        } finally {
            socket.close();
        }
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }

}
