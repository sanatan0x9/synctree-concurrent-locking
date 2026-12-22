package com.synctree.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "synctree")
public class SyncTreeProperties {

    private long defaultLockTimeoutMs = 2000L;
    private int maxTreeNodes = 10_000;
    private int maxTrees = 256;

    public long getDefaultLockTimeoutMs() {
        return defaultLockTimeoutMs;
    }

    public void setDefaultLockTimeoutMs(long defaultLockTimeoutMs) {
        this.defaultLockTimeoutMs = defaultLockTimeoutMs;
    }

    public int getMaxTreeNodes() {
        return maxTreeNodes;
    }

    public void setMaxTreeNodes(int maxTreeNodes) {
        this.maxTreeNodes = maxTreeNodes;
    }

    public int getMaxTrees() {
        return maxTrees;
    }

    public void setMaxTrees(int maxTrees) {
        this.maxTrees = maxTrees;
    }
}
