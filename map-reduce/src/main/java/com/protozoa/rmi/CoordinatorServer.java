package com.protozoa.rmi;

import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;

public class CoordinatorServer {

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            printUsage();
            System.exit(1);
        }

        String inputDir = args[0];
        String workDir = args[1];
        int nReduce = Integer.parseInt(args[2]);
        int rmiPort = args.length > 3 ? Integer.parseInt(args[3]) : 1099;
        int minWorkers = args.length > 4 ? Integer.parseInt(args[4]) : 1;

        JobConfig config = new JobConfig(inputDir, workDir, nReduce, minWorkers);

        CoordinatorServiceImpl coordinator = new CoordinatorServiceImpl();
        coordinator.setPendingConfig(config);

        Registry registry = LocateRegistry.createRegistry(rmiPort);
        registry.rebind(CoordinatorServiceImpl.SERVICE_NAME, coordinator);

        System.out.println("Coordinator RMI server running on port " + rmiPort);
        System.out.println("Waiting for " + minWorkers + " worker(s) to register...");
        System.out.println("Input dir: " + inputDir);
        System.out.println("Work dir:  " + workDir);
        System.out.println("nReduce:   " + nReduce);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            coordinator.shutdown();
            UnicastRemoteObject.unexportObject(coordinator, true);
        }));

        while (!coordinator.isJobDone()) {
            Thread.sleep(1000);
            JobPhase phase = coordinator.getPhase();
            if (phase != JobPhase.WAITING && phase != JobPhase.DONE) {
                JobMetrics m = coordinator.getMetrics();
                System.out.printf("[Status] phase=%s workers=%d/%d completed=%d reassigned=%d%n",
                        phase, m.getActiveWorkers(), m.getRegisteredWorkers(),
                        m.getTasksCompleted(), m.getTasksReassigned());
            }
        }

        System.out.println(coordinator.getMetrics());
    }

    private static void printUsage() {
        System.out.println("Usage: CoordinatorServer <inputDir> <workDir> <nReduce> [rmiPort] [minWorkers]");
        System.out.println("  Example: CoordinatorServer ./input ./work 5 1099 3");
    }
}
