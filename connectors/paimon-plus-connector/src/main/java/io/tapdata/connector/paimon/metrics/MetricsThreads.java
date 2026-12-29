package io.tapdata.connector.paimon.metrics;

final class MetricsThreads {
    private MetricsThreads() {}

    private static final ThreadGroup GROUP = group();

    private static ThreadGroup group() {
        ThreadGroup group = Thread.currentThread().getThreadGroup();
        while (group.getParent() != null) group = group.getParent();
        return new ThreadGroup(group, "paimon-metrics");
    }

    static Thread create(Runnable work, String name) {
        Thread thread = new Thread(GROUP, work, name);
        thread.setDaemon(true);
        thread.setContextClassLoader(null);
        return thread;
    }
}
