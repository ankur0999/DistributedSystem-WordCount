package com.protozoa;

import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

public class Coordinator {

    public static final int SUCCESS = Integer.MAX_VALUE;

    private final BlockingQueue<Work> tasks;
    private final ReentrantLock lock = new ReentrantLock();

    private int[] terms;
    private CountDownLatch latch;

    private final int nMap;
    private final int nReduce;

    private volatile boolean done;

    public Coordinator(String[] files, int nReduce) {

        this.nMap = files.length;
        this.nReduce = nReduce;
        this.done = false;

        int bufferSize = Math.max(files.length, nReduce);

        this.tasks = new LinkedBlockingQueue<>(bufferSize);
        this.terms = new int[files.length];

        this.latch = new CountDownLatch(files.length);

        for (int i = 0; i < files.length; i++) {
            Work work = new Work(
                    WorkType.MAP,
                    files[i],
                    i,
                    nReduce,
                    nMap
            );

            tasks.offer(work);
        }

        new Thread(this::startReduceWork).start();
    }

    public void callGetWork(WorkArgs args, WorkReply reply) {

        Work work = tasks.poll();

        if (work == null) {
            reply.setHasWork(false);
            return;
        }

        reply.setHasWork(true);
        reply.setWork(work);

        lock.lock();
        try {
            reply.setTerm(terms[work.getFileIndex()]);
        } finally {
            lock.unlock();
        }

        new Thread(() -> {

            try {
                Thread.sleep(10000);
            } catch (InterruptedException ignored) {
            }

            lock.lock();
            try {

                if (terms[work.getFileIndex()] == SUCCESS) {
                    return;
                }

                terms[work.getFileIndex()]++;

                tasks.offer(work);

            } finally {
                lock.unlock();
            }

        }).start();
    }

    public void callReport(ReportArgs args, ReportReply reply) {

        lock.lock();

        try {

            if (terms[args.getWork().getFileIndex()] != args.getTerm()) {

                reply.setSuccess(false);
                return;
            }

            terms[args.getWork().getFileIndex()] = SUCCESS;

            latch.countDown();

            reply.setSuccess(true);

        } finally {
            lock.unlock();
        }
    }

    private void startReduceWork() {

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        terms = new int[nReduce];

        latch = new CountDownLatch(nReduce);

        for (int i = 0; i < nReduce; i++) {

            Work work = new Work(
                    WorkType.REDUCE,
                    null,
                    i,
                    nReduce,
                    nMap
            );

            tasks.offer(work);
        }

        new Thread(this::workDone).start();
    }

    private void workDone() {

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        done = true;
    }

    public boolean isDone() {
        return done;
    }
}
