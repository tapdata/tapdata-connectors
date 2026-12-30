/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.utils;

import org.slf4j.Logger;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Arrays;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Connector override for Apache Paimon 1.3.2 {@code ThreadUtils}.
 *
 * <p>Pinned to {@code org.apache.paimon:paimon-api:1.3.2} ({@code 5c59e6cb01}).
 * Attaches Paimon shared/daemon pool threads to the root {@link ThreadGroup} with a stable
 * connector {@link ClassLoader} instead of capturing a transient Tapdata task {@code ThreadGroup}
 * (which causes {@link IllegalThreadStateException} after task teardown and blocks PDK
 * {@code ConnectorOnTaskThreadGroup.destroy()}).
 */
public class ThreadUtils {

    private static final ThreadGroup ROOT_THREAD_GROUP = resolveRootThreadGroup();

    private static ThreadGroup resolveRootThreadGroup() {
        ThreadGroup group = Thread.currentThread().getThreadGroup();
        while (group != null && group.getParent() != null) {
            group = group.getParent();
        }
        return group;
    }

    public static String currentStackString() {
        StackTraceElement[] trace = Thread.getAllStackTraces().get(Thread.currentThread());
        if (trace == null) {
            return "";
        }
        StringBuilder builder = new StringBuilder();
        for (StackTraceElement traceElement : trace) {
            builder.append("\nat ").append(traceElement);
        }
        return builder.toString();
    }

    public static void errorLogThreadDump(Logger logger) {
        ThreadInfo[] perThreadInfo =
                ManagementFactory.getThreadMXBean().dumpAllThreads(true, true);
        logger.error(
                "Thread dump: \n{}",
                Arrays.stream(perThreadInfo).map(Object::toString).collect(Collectors.joining()));
    }

    public static boolean stackContains(String name) {
        StackTraceElement[] ss = new RuntimeException().getStackTrace();
        for (StackTraceElement s : ss) {
            if (s.toString().contains(name)) {
                return true;
            }
        }
        return false;
    }

    public static ThreadFactory newDaemonThreadFactory(String prefix) {
        final ThreadFactory namedFactory = getNamedThreadFactory(prefix);
        return r -> {
            Thread t = namedFactory.newThread(r);
            if (!t.isDaemon()) {
                t.setDaemon(true);
            }
            if (t.getPriority() != Thread.NORM_PRIORITY) {
                t.setPriority(Thread.NORM_PRIORITY);
            }
            return t;
        };
    }

    private static ThreadFactory getNamedThreadFactory(final String prefix) {
        final ClassLoader stableClassLoader = ThreadUtils.class.getClassLoader();
        return new ThreadFactory() {
            private final AtomicInteger threadNumber = new AtomicInteger(1);

            @Override
            public Thread newThread(Runnable r) {
                String name = prefix + "-t" + this.threadNumber.getAndIncrement();
                Thread thread = new Thread(ROOT_THREAD_GROUP, r, name);
                thread.setContextClassLoader(stableClassLoader);
                return thread;
            }
        };
    }
}
