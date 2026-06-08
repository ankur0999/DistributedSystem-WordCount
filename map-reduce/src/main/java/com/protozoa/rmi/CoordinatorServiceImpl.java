package com.protozoa.rmi;

import com.protozoa.ReportArgs;
import com.protozoa.ReportReply;
import com.protozoa.Work;
import com.protozoa.WorkReply;
import com.protozoa.WorkType;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

public class CoordinatorServiceImpl extends UnicastRemoteObject implements CoordinatorService {

    public static final int SUCCESS = Integer.MAX_VALUE;
    public static final String SERVICE_NAME = "CoordinatorService";

    private final ReentrantLock lock = new ReentrantLock();
    private final ConcurrentHashMap<String, WorkerInfo> workers = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private BlockingQueue<Work> taskQueue;
    private int[] terms;
    private CountDownLatch phaseLatch;

    private JobConfig config;
    private JobMetrics metrics = new JobMetrics();
    private JobPhase phase = JobPhase.WAITING;

    private int nMap;
    private int nReduce;
    private String workDir;
    private volatile boolean jobSubmitted;
    private volatile boolean jobDone;

    public CoordinatorServiceImpl() throws RemoteException {
        super();
        metrics.setPhase(JobPhase.WAITING);
        scheduler.scheduleAtFixedRate(this::monitorWorkers, 2, 2, TimeUnit.SECONDS);
    }

    @Override
    public RegisterReply registerWorker(String hostname) {
        String workerId = UUID.randomUUID().toString();
        WorkerInfo info = new WorkerInfo(workerId, hostname, System.currentTimeMillis());
        workers.put(workerId, info);

        metrics.setRegisteredWorkers(workers.size());
        updateActiveWorkerCount();

        System.out.println("[Coordinator] Worker registered: " + workerId + " @ " + hostname
                + " (total: " + workers.size() + ")");

        maybeStartJob();

        return new RegisterReply(workerId, true, "Registered successfully");
    }

    @Override
    public void heartbeat(String workerId) throws RemoteException {
        WorkerInfo info = workers.get(workerId);
        if (info != null && info.isAlive()) {
            info.setLastHeartbeatMs(System.currentTimeMillis());
        }
    }

    @Override
    public void unregisterWorker(String workerId) {
        WorkerInfo info = workers.remove(workerId);
        if (info != null) {
            info.setAlive(false);
            reassignWorkerTasks(workerId, "worker unregistered");
            metrics.setRegisteredWorkers(workers.size());
            updateActiveWorkerCount();
        }
    }

    @Override
    public WorkReply requestWork(String workerId) {
        WorkReply reply = new WorkReply();

        WorkerInfo worker = workers.get(workerId);
        if (worker == null || !worker.isAlive()) {
            reply.setHasWork(false);
            return reply;
        }

        worker.setLastHeartbeatMs(System.currentTimeMillis());

        if (phase == JobPhase.WAITING || phase == JobPhase.DONE || taskQueue == null) {
            reply.setHasWork(false);
            return reply;
        }

        Work work = taskQueue.poll();
        if (work == null) {
            reply.setHasWork(false);
            return reply;
        }

        lock.lock();
        try {
            int term = terms[work.getFileIndex()];
            reply.setHasWork(true);
            reply.setWork(work);
            reply.setTerm(term);

            WorkAssignment assignment = new WorkAssignment(work, term, System.currentTimeMillis());
            worker.setCurrentAssignment(assignment);

            scheduleTaskTimeout(work, workerId, term);
        } finally {
            lock.unlock();
        }

        return reply;
    }

    @Override
    public ReportReply reportComplete(String workerId, ReportArgs args) {
        ReportReply reply = new ReportReply();

        WorkerInfo worker = workers.get(workerId);
        if (worker == null) {
            reply.setSuccess(false);
            return reply;
        }

        lock.lock();
        try {
            Work work = args.getWork();
            int index = work.getFileIndex();

            if (terms[index] != args.getTerm()) {
                reply.setSuccess(false);
                return reply;
            }

            terms[index] = SUCCESS;
            phaseLatch.countDown();
            metrics.setTasksCompleted(metrics.getTasksCompleted() + 1);
            worker.setCurrentAssignment(null);
            reply.setSuccess(true);
        } finally {
            lock.unlock();
        }

        return reply;
    }

    @Override
    public synchronized void submitJob(JobConfig jobConfig) throws RemoteException {
        if (jobSubmitted) {
            throw new RemoteException("Job already submitted");
        }

        this.config = jobConfig;
        this.workDir = jobConfig.getWorkDir();
        this.nReduce = jobConfig.getNReduce();

        try {
            Files.createDirectories(Path.of(workDir));
        } catch (IOException e) {
            throw new RemoteException("Failed to create work directory", e);
        }

        List<String> files = discoverInputFiles(jobConfig.getInputDir());
        if (files.isEmpty()) {
            throw new RemoteException("No input files found in: " + jobConfig.getInputDir());
        }

        nMap = files.size();
        jobSubmitted = true;
        jobDone = false;

        metrics = new JobMetrics();
        metrics.setPhase(JobPhase.MAP);
        metrics.setJobStartMs(System.currentTimeMillis());
        metrics.setMapPhaseStartMs(metrics.getJobStartMs());
        metrics.setTotalInputFiles(nMap);
        metrics.setTotalMapTasks(nMap);
        metrics.setTotalShuffleTasks(nReduce);
        metrics.setTotalReduceTasks(nReduce);
        metrics.setTotalInputBytes(computeTotalBytes(files));
        metrics.setSequentialBaselineSec(estimateSequentialBaseline(files));
        metrics.setRegisteredWorkers(workers.size());
        updateActiveWorkerCount();

        phase = JobPhase.MAP;
        terms = new int[nMap];
        phaseLatch = new CountDownLatch(nMap);
        taskQueue = new LinkedBlockingQueue<>(Math.max(nMap, nReduce));

        for (int i = 0; i < nMap; i++) {
            taskQueue.offer(new Work(WorkType.MAP, files.get(i), i, nReduce, nMap, workDir));
        }

        System.out.println("[Coordinator] Job started: " + nMap + " map tasks, "
                + nReduce + " reduce partitions, workDir=" + workDir);

        new Thread(this::advanceToShufflePhase, "phase-shuffle").start();
    }

    @Override
    public boolean isJobDone() {
        return jobDone;
    }

    @Override
    public JobMetrics getMetrics() {
        metrics.setRegisteredWorkers(workers.size());
        updateActiveWorkerCount();
        metrics.finalizeMetrics();
        return metrics;
    }

    @Override
    public JobPhase getPhase() {
        return phase;
    }

    private void maybeStartJob() {
        if (config == null || jobSubmitted) {
            return;
        }
        if (workers.size() >= config.getMinWorkers()) {
            try {
                submitJob(config);
            } catch (RemoteException e) {
                System.err.println("[Coordinator] Failed to auto-start job: " + e.getMessage());
            }
        }
    }

    private void advanceToShufflePhase() {
        awaitPhaseLatch();

        lock.lock();
        try {
            metrics.setMapPhaseEndMs(System.currentTimeMillis());
            metrics.setShufflePhaseStartMs(System.currentTimeMillis());
            phase = JobPhase.SHUFFLE;
            metrics.setPhase(JobPhase.SHUFFLE);

            terms = new int[nReduce];
            phaseLatch = new CountDownLatch(nReduce);

            for (int i = 0; i < nReduce; i++) {
                taskQueue.offer(new Work(WorkType.SHUFFLE, null, i, nReduce, nMap, workDir));
            }

            System.out.println("[Coordinator] Map phase complete. Starting SHUFFLE phase.");
        } finally {
            lock.unlock();
        }

        new Thread(this::advanceToReducePhase, "phase-reduce").start();
    }

    private void advanceToReducePhase() {
        awaitPhaseLatch();

        lock.lock();
        try {
            metrics.setShufflePhaseEndMs(System.currentTimeMillis());
            metrics.setReducePhaseStartMs(System.currentTimeMillis());
            phase = JobPhase.REDUCE;
            metrics.setPhase(JobPhase.REDUCE);

            terms = new int[nReduce];
            phaseLatch = new CountDownLatch(nReduce);

            for (int i = 0; i < nReduce; i++) {
                taskQueue.offer(new Work(WorkType.REDUCE, null, i, nReduce, nMap, workDir));
            }

            System.out.println("[Coordinator] Shuffle phase complete. Starting REDUCE phase.");
        } finally {
            lock.unlock();
        }

        new Thread(this::finishJob, "phase-done").start();
    }

    private void finishJob() {
        awaitPhaseLatch();

        lock.lock();
        try {
            metrics.setReducePhaseEndMs(System.currentTimeMillis());
            metrics.setJobEndMs(System.currentTimeMillis());
            phase = JobPhase.DONE;
            metrics.setPhase(JobPhase.DONE);
            jobDone = true;
            metrics.finalizeMetrics();
            System.out.println("[Coordinator] Job complete.\n" + metrics);
        } finally {
            lock.unlock();
        }
    }

    private void awaitPhaseLatch() {
        try {
            phaseLatch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void scheduleTaskTimeout(Work work, String workerId, int term) {
        long timeoutMs = config != null ? config.getTaskTimeoutMs() : 60_000;

        scheduler.schedule(() -> {
            lock.lock();
            try {
                int index = work.getFileIndex();
                if (terms[index] == SUCCESS || terms[index] != term) {
                    return;
                }

                WorkerInfo worker = workers.get(workerId);
                if (worker != null && worker.getCurrentAssignment() != null) {
                    WorkAssignment assignment = worker.getCurrentAssignment();
                    if (assignment.getTaskIndex() == index && assignment.getTerm() == term) {
                        reassignTask(work, workerId, "task timeout");
                    }
                }
            } finally {
                lock.unlock();
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);
    }

    private void monitorWorkers() {
        if (config == null || phase == JobPhase.WAITING || phase == JobPhase.DONE) {
            return;
        }

        long now = System.currentTimeMillis();
        long timeout = config.getHeartbeatTimeoutMs();

        for (WorkerInfo worker : workers.values()) {
            if (!worker.isAlive()) {
                continue;
            }

            if (now - worker.getLastHeartbeatMs() > timeout) {
                worker.setAlive(false);
                System.out.println("[Coordinator] Worker failed (heartbeat timeout): "
                        + worker.getWorkerId());
                reassignWorkerTasks(worker.getWorkerId(), "heartbeat timeout");
            }
        }

        updateActiveWorkerCount();
    }

    private void reassignWorkerTasks(String workerId, String reason) {
        WorkerInfo worker = workers.get(workerId);
        if (worker == null || worker.getCurrentAssignment() == null) {
            return;
        }

        WorkAssignment assignment = worker.getCurrentAssignment();
        reassignTask(assignment.getWork(), workerId, reason);
        worker.setCurrentAssignment(null);
    }

    private void reassignTask(Work work, String failedWorkerId, String reason) {
        lock.lock();
        try {
            int index = work.getFileIndex();
            if (terms[index] == SUCCESS) {
                return;
            }

            terms[index]++;
            taskQueue.offer(work);
            metrics.setTasksReassigned(metrics.getTasksReassigned() + 1);

            System.out.println("[Coordinator] Reassigned " + work.getWorkType()
                    + " task " + index + " from worker " + failedWorkerId
                    + " (reason: " + reason + ", new term=" + terms[index] + ")");
        } finally {
            lock.unlock();
        }
    }

    private void updateActiveWorkerCount() {
        int active = (int) workers.values().stream().filter(WorkerInfo::isAlive).count();
        metrics.setActiveWorkers(active);
    }

    private List<String> discoverInputFiles(String inputDir) {
        List<String> files = new ArrayList<>();
        Path dir = Path.of(inputDir);

        if (!Files.isDirectory(dir)) {
            return files;
        }

        try (Stream<Path> stream = Files.list(dir)) {
            stream.filter(Files::isRegularFile)
                    .sorted(Comparator.comparing(Path::getFileName))
                    .forEach(path -> files.add(path.toAbsolutePath().toString()));
        } catch (IOException e) {
            System.err.println("[Coordinator] Failed to list input dir: " + e.getMessage());
        }

        return files;
    }

    private long computeTotalBytes(List<String> files) {
        long total = 0;
        for (String file : files) {
            try {
                total += Files.size(Path.of(file));
            } catch (IOException ignored) {
            }
        }
        return total;
    }

    private double estimateSequentialBaseline(List<String> files) {
        long totalBytes = computeTotalBytes(files);
        // Rough estimate: ~50 MB/s single-threaded processing throughput for word count
        return Math.max(0.05, totalBytes / (50.0 * 1024 * 1024));
    }

    public void setPendingConfig(JobConfig config) {
        this.config = config;
    }

    public void shutdown() {
        scheduler.shutdownNow();
    }
}
