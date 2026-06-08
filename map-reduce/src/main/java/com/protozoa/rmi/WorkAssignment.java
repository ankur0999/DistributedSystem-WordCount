package com.protozoa.rmi;

import com.protozoa.Work;
import com.protozoa.WorkType;

import java.io.Serializable;

public class WorkAssignment implements Serializable {

    private static final long serialVersionUID = 1L;

    private final WorkType workType;
    private final int taskIndex;
    private final int term;
    private final long assignedAtMs;
    private final Work work;

    public WorkAssignment(Work work, int term, long assignedAtMs) {
        this.work = work;
        this.workType = work.getWorkType();
        this.taskIndex = work.getFileIndex();
        this.term = term;
        this.assignedAtMs = assignedAtMs;
    }

    public WorkType getWorkType() {
        return workType;
    }

    public int getTaskIndex() {
        return taskIndex;
    }

    public int getTerm() {
        return term;
    }

    public long getAssignedAtMs() {
        return assignedAtMs;
    }

    public Work getWork() {
        return work;
    }
}
