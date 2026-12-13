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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.apache.activemq.broker.region.group.CachedMessageGroupMapFactory;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.junit.Before;
import org.junit.Test;

public class TypedFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";
    private static final String GROUP_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";

    @Before
    public void setUp() {
        TraversalTargetService.INSTANCES.set(0);
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory",
                    e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
    }

    // a service outside of the configured directory is never loaded
    @Test
    public void testPathTraversalNotInstantiated() throws Exception {
        TypedFactoryFinder<Object> finder = new TypedFactoryFinder<>(GROUP_FACTORY_PATH, Object.class);

        try {
            finder.newInstance("../traversal-test/" + TraversalTargetService.SERVICE_KEY);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators",
                    e.getMessage());
        }
        assertEquals(0, TraversalTargetService.INSTANCES.get());

        // but can be loaded from its own directory
        finder = new TypedFactoryFinder<>(TraversalTargetService.SERVICE_PATH, Object.class);
        assertEquals(TraversalTargetService.class,
                finder.newInstance(TraversalTargetService.SERVICE_KEY).getClass());
        assertEquals(1, TraversalTargetService.INSTANCES.get());
    }

    @Test
    public void testNullKey() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance(null);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not be null", e.getMessage());
        }
    }

    // Verify interface check works to at least verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<>(WIREFORMAT_FACTORY_PATH,
                TransportFactory.class);
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    @Test
    public void testValidateClass() throws Exception {
        TypedFactoryFinder.validateClass(SimpleMessageGroupMapFactory.class, MessageGroupMapFactory.class);

        try {
            TypedFactoryFinder.validateClass(TcpTransportFactory.class, MessageGroupMapFactory.class);
            fail("should have failed validation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains(TcpTransportFactory.class.getName() + " is not assignable to interface "
                    + MessageGroupMapFactory.class.getName()));
        }
    }

    @Test
    public void testNewInstance() throws Exception {
        TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertEquals(TcpTransportFactory.class, finder.newInstance("tcp").getClass());
        assertEquals(SslTransportFactory.class, finder.newInstance("ssl").getClass());
        // should not contain backslashes, even on Windows
        assertFalse(finder.resolvePath("tcp").contains("\\"));
        assertEquals(TRANSPORT_FACTORY_PATH + "tcp", finder.resolvePath("tcp"));

        try {
            // abc is allowed but we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }

        TypedFactoryFinder<MessageGroupMapFactory> groupFinder = new TypedFactoryFinder<>(GROUP_FACTORY_PATH,
                MessageGroupMapFactory.class);
        assertEquals(SimpleMessageGroupMapFactory.class, groupFinder.newInstance("simple").getClass());
        assertEquals(CachedMessageGroupMapFactory.class, groupFinder.newInstance("cached").getClass());
    }

    @Test
    public void testBackslashReplace() throws Exception {
        // Forward slashes are usually used but this test uses backslashes to
        // test that resolvePath() will replace any backslashes
        String backslashPath = GROUP_FACTORY_PATH.replace("/", "\\");
        TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(backslashPath,
                MessageGroupMapFactory.class);
        assertNotNull(finder.newInstance("simple"));
        // should not contain backslashes
        assertFalse(finder.resolvePath("simple").contains("\\"));
    }
}
