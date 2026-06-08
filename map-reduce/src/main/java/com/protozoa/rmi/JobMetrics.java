package com.protozoa.rmi;

import java.io.Serializable;

public class JobMetrics implements Serializable {

    private static final long serialVersionUID = 1L;

    private JobPhase phase;
    private long jobStartMs;
    private long jobEndMs;
    private long mapPhaseStartMs;
    private long mapPhaseEndMs;
    private long shufflePhaseStartMs;
    private long shufflePhaseEndMs;
    private long reducePhaseStartMs;
    private long reducePhaseEndMs;

    private int totalMapTasks;
    private int totalShuffleTasks;
    private int totalReduceTasks;
    private int totalInputFiles;
    private long totalInputBytes;

    private int tasksCompleted;
    private int tasksReassigned;
    private int registeredWorkers;
    private int activeWorkers;

    private double executionTimeSec;
    private double mapPhaseSec;
    private double shufflePhaseSec;
    private double reducePhaseSec;
    private double throughputFilesPerSec;
    private double throughputBytesPerSec;
    private double sequentialBaselineSec;
    private double speedup;

    public JobPhase getPhase() {
        return phase;
    }

    public void setPhase(JobPhase phase) {
        this.phase = phase;
    }

    public long getJobStartMs() {
        return jobStartMs;
    }

    public void setJobStartMs(long jobStartMs) {
        this.jobStartMs = jobStartMs;
    }

    public long getJobEndMs() {
        return jobEndMs;
    }

    public void setJobEndMs(long jobEndMs) {
        this.jobEndMs = jobEndMs;
    }

    public long getMapPhaseStartMs() {
        return mapPhaseStartMs;
    }

    public void setMapPhaseStartMs(long mapPhaseStartMs) {
        this.mapPhaseStartMs = mapPhaseStartMs;
    }

    public long getMapPhaseEndMs() {
        return mapPhaseEndMs;
    }

    public void setMapPhaseEndMs(long mapPhaseEndMs) {
        this.mapPhaseEndMs = mapPhaseEndMs;
    }

    public long getShufflePhaseStartMs() {
        return shufflePhaseStartMs;
    }

    public void setShufflePhaseStartMs(long shufflePhaseStartMs) {
        this.shufflePhaseStartMs = shufflePhaseStartMs;
    }

    public long getShufflePhaseEndMs() {
        return shufflePhaseEndMs;
    }

    public void setShufflePhaseEndMs(long shufflePhaseEndMs) {
        this.shufflePhaseEndMs = shufflePhaseEndMs;
    }

    public long getReducePhaseStartMs() {
        return reducePhaseStartMs;
    }

    public void setReducePhaseStartMs(long reducePhaseStartMs) {
        this.reducePhaseStartMs = reducePhaseStartMs;
    }

    public long getReducePhaseEndMs() {
        return reducePhaseEndMs;
    }

    public void setReducePhaseEndMs(long reducePhaseEndMs) {
        this.reducePhaseEndMs = reducePhaseEndMs;
    }

    public int getTotalMapTasks() {
        return totalMapTasks;
    }

    public void setTotalMapTasks(int totalMapTasks) {
        this.totalMapTasks = totalMapTasks;
    }

    public int getTotalShuffleTasks() {
        return totalShuffleTasks;
    }

    public void setTotalShuffleTasks(int totalShuffleTasks) {
        this.totalShuffleTasks = totalShuffleTasks;
    }

    public int getTotalReduceTasks() {
        return totalReduceTasks;
    }

    public void setTotalReduceTasks(int totalReduceTasks) {
        this.totalReduceTasks = totalReduceTasks;
    }

    public int getTotalInputFiles() {
        return totalInputFiles;
    }

    public void setTotalInputFiles(int totalInputFiles) {
        this.totalInputFiles = totalInputFiles;
    }

    public long getTotalInputBytes() {
        return totalInputBytes;
    }

    public void setTotalInputBytes(long totalInputBytes) {
        this.totalInputBytes = totalInputBytes;
    }

    public int getTasksCompleted() {
        return tasksCompleted;
    }

    public void setTasksCompleted(int tasksCompleted) {
        this.tasksCompleted = tasksCompleted;
    }

    public int getTasksReassigned() {
        return tasksReassigned;
    }

    public void setTasksReassigned(int tasksReassigned) {
        this.tasksReassigned = tasksReassigned;
    }

    public int getRegisteredWorkers() {
        return registeredWorkers;
    }

    public void setRegisteredWorkers(int registeredWorkers) {
        this.registeredWorkers = registeredWorkers;
    }

    public int getActiveWorkers() {
        return activeWorkers;
    }

    public void setActiveWorkers(int activeWorkers) {
        this.activeWorkers = activeWorkers;
    }

    public double getExecutionTimeSec() {
        return executionTimeSec;
    }

    public void setExecutionTimeSec(double executionTimeSec) {
        this.executionTimeSec = executionTimeSec;
    }

    public double getMapPhaseSec() {
        return mapPhaseSec;
    }

    public void setMapPhaseSec(double mapPhaseSec) {
        this.mapPhaseSec = mapPhaseSec;
    }

    public double getShufflePhaseSec() {
        return shufflePhaseSec;
    }

    public void setShufflePhaseSec(double shufflePhaseSec) {
        this.shufflePhaseSec = shufflePhaseSec;
    }

    public double getReducePhaseSec() {
        return reducePhaseSec;
    }

    public void setReducePhaseSec(double reducePhaseSec) {
        this.reducePhaseSec = reducePhaseSec;
    }

    public double getThroughputFilesPerSec() {
        return throughputFilesPerSec;
    }

    public void setThroughputFilesPerSec(double throughputFilesPerSec) {
        this.throughputFilesPerSec = throughputFilesPerSec;
    }

    public double getThroughputBytesPerSec() {
        return throughputBytesPerSec;
    }

    public void setThroughputBytesPerSec(double throughputBytesPerSec) {
        this.throughputBytesPerSec = throughputBytesPerSec;
    }

    public double getSequentialBaselineSec() {
        return sequentialBaselineSec;
    }

    public void setSequentialBaselineSec(double sequentialBaselineSec) {
        this.sequentialBaselineSec = sequentialBaselineSec;
    }

    public double getSpeedup() {
        return speedup;
    }

    public void setSpeedup(double speedup) {
        this.speedup = speedup;
    }

    public void finalizeMetrics() {
        if (jobEndMs > jobStartMs) {
            executionTimeSec = (jobEndMs - jobStartMs) / 1000.0;
        }
        if (mapPhaseEndMs > mapPhaseStartMs) {
            mapPhaseSec = (mapPhaseEndMs - mapPhaseStartMs) / 1000.0;
        }
        if (shufflePhaseEndMs > shufflePhaseStartMs) {
            shufflePhaseSec = (shufflePhaseEndMs - shufflePhaseStartMs) / 1000.0;
        }
        if (reducePhaseEndMs > reducePhaseStartMs) {
            reducePhaseSec = (reducePhaseEndMs - reducePhaseStartMs) / 1000.0;
        }
        if (executionTimeSec > 0) {
            throughputFilesPerSec = totalInputFiles / executionTimeSec;
            throughputBytesPerSec = totalInputBytes / executionTimeSec;
        }
        if (sequentialBaselineSec > 0 && executionTimeSec > 0) {
            speedup = sequentialBaselineSec / executionTimeSec;
        }
    }

    @Override
    public String toString() {
        finalizeMetrics();
        return """
                === MapReduce Job Metrics ===
                Phase:                  %s
                Input files:            %d (%d bytes)
                Workers (active/total): %d / %d
                Map tasks:              %d (%.2f sec)
                Shuffle tasks:          %d (%.2f sec)
                Reduce tasks:           %d (%.2f sec)
                Tasks completed:        %d
                Tasks reassigned:       %d
                Total execution:        %.2f sec
                Throughput:             %.2f files/sec, %.2f KB/sec
                Sequential baseline:    %.2f sec
                Speedup:                %.2fx
                """.formatted(
                phase,
                totalInputFiles, totalInputBytes,
                activeWorkers, registeredWorkers,
                totalMapTasks, mapPhaseSec,
                totalShuffleTasks, shufflePhaseSec,
                totalReduceTasks, reducePhaseSec,
                tasksCompleted,
                tasksReassigned,
                executionTimeSec,
                throughputFilesPerSec,
                throughputBytesPerSec / 1024.0,
                sequentialBaselineSec,
                speedup
        );
    }
}
