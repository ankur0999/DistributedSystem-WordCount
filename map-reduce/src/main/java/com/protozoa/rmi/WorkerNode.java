package com.protozoa.rmi;

import com.protozoa.MapReduceEngine;
import com.protozoa.ReportArgs;
import com.protozoa.Work;
import com.protozoa.WorkReply;
import com.protozoa.WorkType;

import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.concurrent.TimeUnit;

public class WorkerNode implements Runnable {

    private final String coordinatorHost;
    private final int registryPort;
    private final String hostname;
    private final long heartbeatIntervalMs;

    private CoordinatorService coordinator;
    private String workerId;
    private volatile boolean running = true;

    public WorkerNode(String coordinatorHost, int registryPort, String hostname,
                      long heartbeatIntervalMs) {
        this.coordinatorHost = coordinatorHost;
        this.registryPort = registryPort;
        this.hostname = hostname;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public void connect() throws RemoteException, NotBoundException {
        Registry registry = LocateRegistry.getRegistry(coordinatorHost, registryPort);
        coordinator = (CoordinatorService) registry.lookup(CoordinatorServiceImpl.SERVICE_NAME);

        RegisterReply reply = coordinator.registerWorker(hostname);
        if (!reply.isSuccess()) {
            throw new RemoteException("Registration failed: " + reply.getMessage());
        }
        workerId = reply.getWorkerId();
        System.out.println("[Worker " + hostname + "] Registered as " + workerId);
    }

    public void startHeartbeat() {
        Thread heartbeatThread = new Thread(() -> {
            while (running) {
                try {
                    if (coordinator != null && workerId != null) {
                        coordinator.heartbeat(workerId);
                    }
                    TimeUnit.MILLISECONDS.sleep(heartbeatIntervalMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (RemoteException e) {
                    System.err.println("[Worker " + hostname + "] Heartbeat failed: " + e.getMessage());
                }
            }
        }, "heartbeat-" + hostname);
        heartbeatThread.setDaemon(true);
        heartbeatThread.start();
    }

    @Override
    public void run() {
        while (running) {
            try {
                WorkReply reply = coordinator.requestWork(workerId);

                if (!reply.isHasWork()) {
                    TimeUnit.SECONDS.sleep(1);
                    continue;
                }

                Work work = reply.getWork();
                int term = reply.getTerm();

                switch (work.getWorkType()) {
                    case MAP -> MapReduceEngine.executeMap(work);
                    case SHUFFLE -> MapReduceEngine.executeShuffle(work);
                    case REDUCE -> MapReduceEngine.executeReduce(work);
                }

                ReportArgs args = new ReportArgs(work, term);
                coordinator.reportComplete(workerId, args);

                System.out.println("[Worker " + hostname + "] Completed "
                        + work.getWorkType() + " task " + work.getFileIndex());

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("[Worker " + hostname + "] Task error: " + e.getMessage());
                try {
                    TimeUnit.SECONDS.sleep(2);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    public void shutdown() {
        running = false;
        if (coordinator != null && workerId != null) {
            try {
                coordinator.unregisterWorker(workerId);
            } catch (RemoteException ignored) {
            }
        }
    }
}
