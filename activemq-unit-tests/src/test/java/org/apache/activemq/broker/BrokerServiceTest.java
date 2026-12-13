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
package org.apache.activemq.broker;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;

import javax.management.ObjectName;

import junit.framework.TestCase;
import org.apache.activemq.broker.jmx.QueueViewMBean;
import org.apache.activemq.broker.region.RegionBroker;
import org.apache.activemq.network.NetworkConnector;
import org.apache.activemq.util.Wait;

/**
 * Tests for the BrokerService class
 * 
 * @author chirino
 */
public class BrokerServiceTest extends TestCase {

    public void testAddRemoveTransportsWithJMX() throws Exception {
        BrokerService service = new BrokerService();
        service.setUseJmx(true);
        service.setPersistent(false);
        TransportConnector connector = service.addConnector("tcp://localhost:0");
        service.start();

        service.removeConnector(connector);
        connector.stop();
        service.stop();
    }

    public void testAddRemoveTransportsWithoutJMX() throws Exception {
        BrokerService service = new BrokerService();
        service.setPersistent(false);
        service.setUseJmx(false);
        TransportConnector connector = service.addConnector("tcp://localhost:0");
        service.start();

        service.removeConnector(connector);
        connector.stop();
        service.stop();
    }

    public void testAddRemoveNetworkWithJMX() throws Exception {
        BrokerService service = new BrokerService();
        service.setPersistent(false);
        service.setUseJmx(true);
        NetworkConnector connector = service.addNetworkConnector("multicast://default?group=group-"+System.currentTimeMillis());
        service.start();

        service.removeNetworkConnector(connector);
        connector.stop();
        service.stop();
    }

    public void testAddRemoveNetworkWithoutJMX() throws Exception {
        BrokerService service = new BrokerService();
        service.setPersistent(false);
        service.setUseJmx(false);
        NetworkConnector connector = service.addNetworkConnector("multicast://default?group=group-"+System.currentTimeMillis());
        service.start();

        service.removeNetworkConnector(connector);
        connector.stop();
        service.stop();
    }
    
    public void testSystemUsage()
    {
        BrokerService service = new BrokerService();
        assertEquals( 1024 * 1024 * 1024, service.getSystemUsage().getMemoryUsage().getLimit() );
        assertEquals( 1024L * 1024 * 1024 * 50, service.getSystemUsage().getTempUsage().getLimit() );
        assertEquals( 1024L * 1024 * 1024 * 100, service.getSystemUsage().getStoreUsage().getLimit() );
    }

    public void testSetBrokerNameInvalidChars() {
        final BrokerService brokerService = new BrokerService();

        // All valid
        brokerService.setBrokerName("valid");
        assertEquals("valid", brokerService.getBrokerName());
        brokerService.setBrokerName("valid123");
        assertEquals("valid123", brokerService.getBrokerName());
        brokerService.setBrokerName("this_is_valid");
        assertEquals("this_is_valid", brokerService.getBrokerName());
        brokerService.setBrokerName("this_123_valid");
        assertEquals("this_123_valid", brokerService.getBrokerName());
        brokerService.setBrokerName("valid-name123");
        assertEquals("valid-name123", brokerService.getBrokerName());
        brokerService.setBrokerName("1235.6789");
        assertEquals("1235.6789", brokerService.getBrokerName());
        brokerService.setBrokerName("valid:123");
        assertEquals("valid:123", brokerService.getBrokerName());

        // Test invalid names
        brokerService.setBrokerName("abc?bad");
        assertEquals("abc_bad", brokerService.getBrokerName());
        brokerService.setBrokerName("#");
        assertEquals("_", brokerService.getBrokerName());
        brokerService.setBrokerName("?");
        assertEquals("_", brokerService.getBrokerName());
        brokerService.setBrokerName("invalid%");
        assertEquals("invalid_", brokerService.getBrokerName());
        brokerService.setBrokerName("\\");
        assertEquals("_", brokerService.getBrokerName());
        brokerService.setBrokerName("<>");
        assertEquals("__", brokerService.getBrokerName());
        brokerService.setBrokerName("abc=");
        assertEquals("abc_", brokerService.getBrokerName());
        brokerService.setBrokerName("name:abc=?bad");
        assertEquals("name:abc__bad", brokerService.getBrokerName());
    }

    public void testRegionBrokerNameIsImmutableAndSanitized() throws Exception {
        BrokerService service = new BrokerService();
        service.setPersistent(false);
        service.setUseJmx(false);
        service.setBrokerName("evil?broker.persistent=false");
        assertEquals("evil_broker.persistent_false", service.getBrokerName());
        service.start();
        try {
            RegionBroker regionBroker = (RegionBroker) service.getRegionBroker();
            assertEquals(service.getBrokerName(), regionBroker.getBrokerName());
            assertEquals(service.getBrokerName(), service.getBroker().getBrokerName());

            try {
                RegionBroker.class.getMethod("setBrokerName", String.class);
                fail("RegionBroker must not allow its broker name to diverge from the BrokerService name");
            } catch (NoSuchMethodException expected) {
            }
            assertTrue("RegionBroker.brokerName must be final",
                Modifier.isFinal(RegionBroker.class.getDeclaredField("brokerName").getModifiers()));
        } finally {
            service.stop();
            service.waitUntilStopped();
        }
    }

    public void testDestinationViewSendTextMessageUsesVmConnectorURI() throws Exception {
        final String injectedBrokerName = "injectedBroker";
        BrokerService service = new BrokerService();
        service.setPersistent(false);
        service.setUseJmx(true);
        service.getManagementContext().setCreateConnector(false);
        service.setBrokerName("sendTextMessageBroker");
        service.start();
        try {
            service.getAdminView().addQueue("TEST.QUEUE");
            ObjectName[] queues = service.getAdminView().getQueues();
            assertEquals(1, queues.length);
            final QueueViewMBean queueView = (QueueViewMBean)
                service.getManagementContext().newProxyInstance(queues[0], QueueViewMBean.class, true);

            // Simulate a region broker name that diverges from the validated BrokerService name and
            // carries vm transport options; sendTextMessage must not build its vm:// URL from it.
            RegionBroker regionBroker = (RegionBroker) service.getRegionBroker();
            Field brokerNameField = RegionBroker.class.getDeclaredField("brokerName");
            brokerNameField.setAccessible(true);
            brokerNameField.set(regionBroker, injectedBrokerName + "?broker.persistent=false&broker.useJmx=false");

            queueView.sendTextMessage("hello");

            assertNull("sendTextMessage created a broker from an injected vm:// URL",
                BrokerRegistry.getInstance().lookup(injectedBrokerName));
            assertTrue("message must be delivered to the managed broker", Wait.waitFor(new Wait.Condition() {
                @Override
                public boolean isSatisified() throws Exception {
                    return queueView.getQueueSize() == 1;
                }
            }, 5000, 100));
        } finally {
            BrokerService injected = BrokerRegistry.getInstance().lookup(injectedBrokerName);
            if (injected != null && injected != service) {
                injected.stop();
            }
            service.stop();
            service.waitUntilStopped();
        }
    }
}
