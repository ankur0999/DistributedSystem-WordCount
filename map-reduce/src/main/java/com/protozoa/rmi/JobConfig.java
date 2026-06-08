package com.protozoa.rmi;

import java.io.Serializable;

public class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String inputDir;
    private String workDir;
    private int nReduce;
    private int minWorkers;
    private long heartbeatTimeoutMs;
    private long taskTimeoutMs;
    private long heartbeatIntervalMs;

    public JobConfig() {
        this.heartbeatTimeoutMs = 15_000;
        this.taskTimeoutMs = 60_000;
        this.heartbeatIntervalMs = 3_000;
        this.minWorkers = 1;
    }

    public JobConfig(String inputDir, String workDir, int nReduce, int minWorkers) {
        this();
        this.inputDir = inputDir;
        this.workDir = workDir;
        this.nReduce = nReduce;
        this.minWorkers = minWorkers;
    }

    public String getInputDir() {
        return inputDir;
    }

    public void setInputDir(String inputDir) {
        this.inputDir = inputDir;
    }

    public String getWorkDir() {
        return workDir;
    }

    public void setWorkDir(String workDir) {
        this.workDir = workDir;
    }

    public int getNReduce() {
        return nReduce;
    }

    public void setNReduce(int nReduce) {
        this.nReduce = nReduce;
    }

    public int getMinWorkers() {
        return minWorkers;
    }

    public void setMinWorkers(int minWorkers) {
        this.minWorkers = minWorkers;
    }

    public long getHeartbeatTimeoutMs() {
        return heartbeatTimeoutMs;
    }

    public void setHeartbeatTimeoutMs(long heartbeatTimeoutMs) {
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
    }

    public long getTaskTimeoutMs() {
        return taskTimeoutMs;
    }

    public void setTaskTimeoutMs(long taskTimeoutMs) {
        this.taskTimeoutMs = taskTimeoutMs;
    }

    public long getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(long heartbeatIntervalMs) {
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }
}
