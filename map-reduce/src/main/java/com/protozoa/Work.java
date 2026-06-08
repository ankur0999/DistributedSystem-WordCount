package com.protozoa;


import java.nio.file.Paths;

/*
 * Example RPC Arguments
 */
class ExampleArgs {
    public int x;
}

class ExampleReply {
    public int y;
}

/*
 * Work Status
 */
enum WorkStatus {
    IDLE,
    START,
    FINISH
}

/*
 * Work Type
 */
public enum WorkType {
    MAP,
    SHUFFLE,
    REDUCE
}

/*
 * Work Definition
 */
public class Work implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private WorkType workType;

    private String filename;

    private int fileIndex;

    private int nMapWork;

    private int nReduce;

    private String workDir;

    public Work() {
    }

    public Work(WorkType workType,
                String filename,
                int fileIndex,
                int nReduce,
                int nMapWork) {
        this(workType, filename, fileIndex, nReduce, nMapWork, ".");
    }

    public Work(WorkType workType,
                String filename,
                int fileIndex,
                int nReduce,
                int nMapWork,
                String workDir) {

        this.workType = workType;
        this.filename = filename;
        this.fileIndex = fileIndex;
        this.nReduce = nReduce;
        this.nMapWork = nMapWork;
        this.workDir = workDir;
    }

    public WorkType getWorkType() {
        return workType;
    }

    public void setWorkType(WorkType workType) {
        this.workType = workType;
    }

    public String getFilename() {
        return filename;
    }

    public void setFilename(String filename) {
        this.filename = filename;
    }

    public int getFileIndex() {
        return fileIndex;
    }

    public void setFileIndex(int fileIndex) {
        this.fileIndex = fileIndex;
    }

    public int getNMapWork() {
        return nMapWork;
    }

    public void setNMapWork(int nMapWork) {
        this.nMapWork = nMapWork;
    }

    public int getNReduce() {
        return nReduce;
    }

    public void setNReduce(int nReduce) {
        this.nReduce = nReduce;
    }

    public String getWorkDir() {
        return workDir;
    }

    public void setWorkDir(String workDir) {
        this.workDir = workDir;
    }
}

/*
 * Work Request RPC
 */
class WorkArgs implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private String workerId;

    public WorkArgs() {
    }

    public WorkArgs(String workerId) {
        this.workerId = workerId;
    }

    public String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(String workerId) {
        this.workerId = workerId;
    }
}

class WorkReply implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private boolean hasWork;

    private Work work;

    private int term;

    public boolean isHasWork() {
        return hasWork;
    }

    public void setHasWork(boolean hasWork) {
        this.hasWork = hasWork;
    }

    public Work getWork() {
        return work;
    }

    public void setWork(Work work) {
        this.work = work;
    }

    public int getTerm() {
        return term;
    }

    public void setTerm(int term) {
        this.term = term;
    }
}

/*
 * Report RPC
 */
class ReportArgs implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private Work work;

    private int term;

    public ReportArgs() {
    }

    public ReportArgs(Work work, int term) {
        this.work = work;
        this.term = term;
    }

    public Work getWork() {
        return work;
    }

    public void setWork(Work work) {
        this.work = work;
    }

    public int getTerm() {
        return term;
    }

    public void setTerm(int term) {
        this.term = term;
    }
}

class ReportReply implements java.io.Serializable {

    private static final long serialVersionUID = 1L;

    private boolean success;

    public boolean isSuccess() {
        return success;
    }

    public void setSuccess(boolean success) {
        this.success = success;
    }
}

/*
 * Equivalent of coordinatorSock()
 */
class CoordinatorUtil {

    public static String coordinatorSock() {

        String user =
                System.getProperty("user.name");

        return Paths.get(
                "/var/tmp",
                "5840-mr-" + user
        ).toString();
    }
}