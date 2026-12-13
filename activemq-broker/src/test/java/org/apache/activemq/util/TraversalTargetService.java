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

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Service class registered under META-INF/services/org/apache/activemq/traversal-test/
 * which is outside of every directory a FactoryFinder is configured with. It records
 * each instantiation so tests can verify that a path traversal key never reaches it.
 */
public class TraversalTargetService {

    public static final String SERVICE_PATH = "META-INF/services/org/apache/activemq/traversal-test/";
    public static final String SERVICE_KEY = "service";

    public static final AtomicInteger INSTANCES = new AtomicInteger();

    public TraversalTargetService() {
        INSTANCES.incrementAndGet();
    }
}
