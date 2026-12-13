/*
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
package org.apache.activemq.broker;

import java.io.IOException;

import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.transport.Transport;
import org.apache.activemq.transport.TransportFilter;
import org.apache.activemq.transport.TransportListener;
import org.apache.activemq.transport.WireFormatNegotiator;
import org.apache.activemq.util.MarshallingValidationUtils;

/**
 * Validates the marshalled properties of the {@link WireFormatInfo} a peer sends
 * before the transport filters above the network transport (inactivity monitoring,
 * wire format negotiation, logging) unmarshal them, which happens before the
 * peer is authenticated.
 * <p>
 * Installed as the listener of the network transport at the bottom of the transport
 * stack of a connection. Once an invalid WireFormatInfo is received the transport is
 * failed and nothing else it receives is passed on.
 *
 * @see <a href="https://www.cve.org/CVERecord?id=CVE-2026-53917">CVE-2026-53917</a>
 */
final class WireFormatInfoValidationListener implements TransportListener {

    private final TransportListener next;
    private volatile boolean failed;

    WireFormatInfoValidationListener(TransportListener next) {
        this.next = next;
    }

    /**
     * Installs the validation below every filter of the given transport stack when it
     * negotiates the OpenWire wire format. Must be called after the listener of the
     * transport stack is set and before the transport is started.
     *
     * @param transport the transport stack of a connection
     */
    static void install(Transport transport) {
        if (transport == null || transport.narrow(WireFormatNegotiator.class) == null) {
            return;
        }

        Transport bottom = transport;
        while (bottom instanceof TransportFilter && ((TransportFilter) bottom).getNext() != null) {
            bottom = ((TransportFilter) bottom).getNext();
        }

        TransportListener listener = bottom.getTransportListener();
        if (listener != null && !(listener instanceof WireFormatInfoValidationListener)) {
            bottom.setTransportListener(new WireFormatInfoValidationListener(listener));
        }
    }

    @Override
    public void onCommand(Object command) {
        if (failed) {
            return;
        }

        if (command instanceof WireFormatInfo) {
            try {
                MarshallingValidationUtils.validateWireFormatInfo((WireFormatInfo) command);
            } catch (IOException e) {
                failed = true;
                next.onException(e);
                return;
            }
        }
        next.onCommand(command);
    }

    @Override
    public void onException(IOException error) {
        next.onException(error);
    }

    @Override
    public void transportInterupted() {
        next.transportInterupted();
    }

    @Override
    public void transportResumed() {
        next.transportResumed();
    }
}
