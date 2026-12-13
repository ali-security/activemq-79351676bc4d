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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;

import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.TraversalTargetService;
import org.junit.Before;
import org.junit.Test;

/**
 * Verifies the broker side factory finders do not allow a key to escape
 * the configured META-INF/services directory (CVE-2026-33227).
 */
public class FactoryFinderPathTraversalTest {

    private static final String TRAVERSAL_KEY = "../traversal-test/" + TraversalTargetService.SERVICE_KEY;

    @Before
    public void setUp() {
        TraversalTargetService.INSTANCES.set(0);
    }

    // the traversal target can be loaded from its own directory, so the
    // tests below are meaningful if it is not instantiated
    @Test
    public void testTraversalTargetIsLoadable() throws Exception {
        Object service = new FactoryFinder(TraversalTargetService.SERVICE_PATH)
                .newInstance(TraversalTargetService.SERVICE_KEY);
        assertEquals(TraversalTargetService.class, service.getClass());
        assertEquals(1, TraversalTargetService.INSTANCES.get());
    }

    @Test
    public void testBrokerFactoryPathTraversal() throws Exception {
        assertBrokerFactoryRejected(TRAVERSAL_KEY, "Provided key may not contain path separators");
        assertBrokerFactoryRejected("..\\traversal-test\\" + TraversalTargetService.SERVICE_KEY,
                "Provided key may not contain path separators");
        assertBrokerFactoryRejected("..", "Provided key escapes the FactoryFinder configured directory");
        assertEquals(0, TraversalTargetService.INSTANCES.get());

        // regular lookups still work
        assertEquals(DefaultBrokerFactory.class, BrokerFactory.createBrokerFactoryHandler("broker").getClass());
    }

    @Test
    public void testGroupFactoryFinderPathTraversal() throws Exception {
        assertGroupFactoryRejected(TRAVERSAL_KEY, "Provided key may not contain path separators");
        assertGroupFactoryRejected("..\\traversal-test\\" + TraversalTargetService.SERVICE_KEY,
                "Provided key may not contain path separators");
        assertGroupFactoryRejected("..", "Provided key escapes the FactoryFinder configured directory");
        assertEquals(0, TraversalTargetService.INSTANCES.get());

        // regular lookups still work
        assertEquals(SimpleMessageGroupMapFactory.class,
                GroupFactoryFinder.createMessageGroupMapFactory("simple").getClass());
    }

    private static void assertBrokerFactoryRejected(String key, String message) {
        try {
            BrokerFactory.createBrokerFactoryHandler(key);
            fail("should have failed to load " + key);
        } catch (IOException e) {
            assertRejected(e, message);
        }
    }

    private static void assertGroupFactoryRejected(String key, String message) {
        try {
            GroupFactoryFinder.createMessageGroupMapFactory(key);
            fail("should have failed to load " + key);
        } catch (IOException e) {
            assertRejected(e, message);
        }
    }

    private static void assertRejected(IOException e, String message) {
        assertEquals("service outside of the configured directory was instantiated: " + e,
                0, TraversalTargetService.INSTANCES.get());
        assertTrue("unexpected cause: " + e.getCause(), e.getCause() instanceof InstantiationException);
        assertEquals(message, e.getCause().getMessage());
    }
}
