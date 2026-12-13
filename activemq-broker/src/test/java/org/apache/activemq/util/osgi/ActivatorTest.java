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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;

import org.apache.activemq.util.FactoryFinder;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.util.TraversalTargetService;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

/**
 * Verifies the OSGi {@link ObjectFactory} does not allow a service path to
 * escape the directory a FactoryFinder is configured with (CVE-2026-33227).
 */
public class ActivatorTest {

    private static final long BUNDLE_ID = 1L;

    private final ClassLoader loader = ActivatorTest.class.getClassLoader();

    private ObjectFactory previousObjectFactory;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        TraversalTargetService.INSTANCES.set(0);
        previousObjectFactory = FactoryFinder.getObjectFactory();
        bundleContext = createBundleContext(createBundle());
        activator = new Activator();
        // registers our bundle and installs the activator as the FactoryFinder object factory
        activator.start(bundleContext);
    }

    @After
    public void tearDown() throws Exception {
        activator.stop(bundleContext);
        FactoryFinder.setObjectFactory(previousObjectFactory);
    }

    @Test
    public void testCreate() throws Exception {
        Object service = activator.create(TraversalTargetService.SERVICE_PATH + TraversalTargetService.SERVICE_KEY);
        assertEquals(TraversalTargetService.class, service.getClass());
        assertEquals(1, TraversalTargetService.INSTANCES.get());

        // lookups through a FactoryFinder use the activator
        service = new FactoryFinder(TraversalTargetService.SERVICE_PATH).newInstance(TraversalTargetService.SERVICE_KEY);
        assertEquals(TraversalTargetService.class, service.getClass());
        assertEquals(2, TraversalTargetService.INSTANCES.get());
    }

    @Test
    public void testServiceNotFound() throws Exception {
        try {
            activator.create(TraversalTargetService.SERVICE_PATH + "missing");
            fail("should have failed");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Service not found"));
        }
    }

    // Same lookup as done for a STOMP "transformation" header when running in OSGi
    @Test
    public void testFactoryFinderPathTraversal() throws Exception {
        FactoryFinder finder = new FactoryFinder("META-INF/services/org/apache/activemq/transport/frametranslator/");
        try {
            Object service = finder.newInstance("../../traversal-test/" + TraversalTargetService.SERVICE_KEY);
            fail("should have failed instantiation, but created " + service);
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }
        assertEquals(0, TraversalTargetService.INSTANCES.get());
    }

    @Test
    public void testCreatePathTraversal() throws Exception {
        try {
            Object service = activator.create("META-INF/services/org/apache/activemq/broker/../traversal-test/"
                    + TraversalTargetService.SERVICE_KEY);
            fail("should have failed instantiation, but created " + service);
        } catch (InstantiationException e) {
            assertEquals("Provided key escapes the FactoryFinder configured directory", e.getMessage());
        }

        try {
            activator.create("META-INF/services/org/apache/activemq/broker/..\\traversal-test\\"
                    + TraversalTargetService.SERVICE_KEY);
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals("Provided key may not contain path separators", e.getMessage());
        }
        assertEquals(0, TraversalTargetService.INSTANCES.get());
    }

    private Bundle createBundle() {
        return (Bundle) Proxy.newProxyInstance(loader, new Class<?>[] {Bundle.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                String name = method.getName();
                if ("getBundleId".equals(name)) {
                    return BUNDLE_ID;
                } else if ("getState".equals(name)) {
                    return Bundle.ACTIVE;
                } else if ("getResource".equals(name)) {
                    return loader.getResource((String) args[0]);
                } else if ("loadClass".equals(name)) {
                    return loader.loadClass((String) args[0]);
                } else if ("adapt".equals(name) && BundleWiring.class.equals(args[0])) {
                    return createBundleWiring();
                }
                return objectMethod(proxy, method, args);
            }
        });
    }

    private BundleContext createBundleContext(final Bundle bundle) {
        return (BundleContext) Proxy.newProxyInstance(loader, new Class<?>[] {BundleContext.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                String name = method.getName();
                if ("getBundle".equals(name) && (args == null || args.length == 0)) {
                    return bundle;
                } else if ("getBundles".equals(name)) {
                    return new Bundle[] {bundle};
                }
                return objectMethod(proxy, method, args);
            }
        });
    }

    private BundleWiring createBundleWiring() {
        return (BundleWiring) Proxy.newProxyInstance(loader, new Class<?>[] {BundleWiring.class}, new InvocationHandler() {
            @Override
            public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                String name = method.getName();
                if ("getCapabilities".equals(name) || "getRequiredWires".equals(name)) {
                    return Collections.emptyList();
                }
                return objectMethod(proxy, method, args);
            }
        });
    }

    // anything else (listener registration, ...) is a no-op
    private static Object objectMethod(Object proxy, Method method, Object[] args) {
        String name = method.getName();
        if ("toString".equals(name)) {
            return "fake-" + method.getDeclaringClass().getSimpleName();
        } else if ("hashCode".equals(name)) {
            return System.identityHashCode(proxy);
        } else if ("equals".equals(name)) {
            return proxy == args[0];
        }
        return null;
    }
}
