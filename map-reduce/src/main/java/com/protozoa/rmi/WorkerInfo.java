package com.protozoa.rmi;

import java.io.Serializable;

public class WorkerInfo implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String workerId;
    private final String hostname;
    private volatile long lastHeartbeatMs;
    private volatile boolean alive;
    private volatile WorkAssignment currentAssignment;

    public WorkerInfo(String workerId, String hostname, long registeredAtMs) {
        this.workerId = workerId;
        this.hostname = hostname;
        this.lastHeartbeatMs = registeredAtMs;
        this.alive = true;
    }

    public String getWorkerId() {
        return workerId;
    }

    public String getHostname() {
        return hostname;
    }

    public long getLastHeartbeatMs() {
        return lastHeartbeatMs;
    }

    public void setLastHeartbeatMs(long lastHeartbeatMs) {
        this.lastHeartbeatMs = lastHeartbeatMs;
    }

    public boolean isAlive() {
        return alive;
    }

    public void setAlive(boolean alive) {
        this.alive = alive;
    }

    public WorkAssignment getCurrentAssignment() {
        return currentAssignment;
    }

    public void setCurrentAssignment(WorkAssignment currentAssignment) {
        this.currentAssignment = currentAssignment;
    }
}
