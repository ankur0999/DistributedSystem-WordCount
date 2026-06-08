package com.protozoa;

import com.protozoa.rmi.*;
import com.protozoa.util.InputFileGenerator;

import java.nio.file.Path;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class Main {

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }

        switch (args[0]) {
            case "local" -> runLocal(args);
            case "distributed" -> runDistributed(args);
            case "generate" -> runGenerate(args);
            default -> {
                System.out.println("Unknown mode: " + args[0]);
                printUsage();
            }
        }
    }

    /** Original in-process MapReduce (no RMI). */
    private static void runLocal(String[] args) throws InterruptedException {
        String inputDir = args.length > 1 ? args[1]
                : "src/main/java/com/protozoa/input";
        int nReduce = args.length > 2 ? Integer.parseInt(args[2]) : 3;
        int numWorkers = args.length > 3 ? Integer.parseInt(args[3]) : 3;

        java.io.File dir = new java.io.File(inputDir);
        String[] files = dir.list((d, name) -> name.endsWith(".txt"));
        if (files == null || files.length == 0) {
            System.err.println("No .txt files in " + inputDir);
            return;
        }

        String[] paths = new String[files.length];
        for (int i = 0; i < files.length; i++) {
            paths[i] = dir.getAbsolutePath() + "/" + files[i];
        }

        long start = System.currentTimeMillis();
        Coordinator coordinator = new Coordinator(paths, nReduce);

        for (int i = 0; i < numWorkers; i++) {
            Worker worker = new Worker(coordinator);
            new Thread(() -> worker.start(wordCountMap, wordCountReduce)).start();
        }

        while (!coordinator.isDone()) {
            Thread.sleep(500);
        }

        long elapsed = System.currentTimeMillis() - start;
        System.out.println("Local mode done in " + elapsed + " ms");
        System.out.println("Output: mr-out-0 .. mr-out-" + (nReduce - 1));
    }

    /** Single-JVM demo: RMI coordinator + configurable workers. */
    private static void runDistributed(String[] args) throws Exception {
        String inputDir = args.length > 1 ? args[1] : "./input";
        String workDir = args.length > 2 ? args[2] : "./work";
        int nReduce = args.length > 3 ? Integer.parseInt(args[3]) : 5;
        int numWorkers = args.length > 4 ? Integer.parseInt(args[4]) : 3;
        int rmiPort = args.length > 5 ? Integer.parseInt(args[5]) : 1099;

        JobConfig config = new JobConfig(inputDir, workDir, nReduce, numWorkers);

        CoordinatorServiceImpl coordinator = new CoordinatorServiceImpl();
        coordinator.setPendingConfig(config);

        Registry registry = LocateRegistry.createRegistry(rmiPort);
        registry.rebind(CoordinatorServiceImpl.SERVICE_NAME, coordinator);

        System.out.println("=== Distributed MapReduce (RMI) ===");
        System.out.println("RMI port:    " + rmiPort);
        System.out.println("Input dir:   " + Path.of(inputDir).toAbsolutePath());
        System.out.println("Work dir:    " + Path.of(workDir).toAbsolutePath());
        System.out.println("Workers:     " + numWorkers);
        System.out.println("nReduce:     " + nReduce);

        List<Thread> workerThreads = new ArrayList<>();
        for (int i = 0; i < numWorkers; i++) {
            String hostname = "worker-" + i;
            WorkerNode node = new WorkerNode("localhost", rmiPort, hostname,
                    config.getHeartbeatIntervalMs());
            node.connect();
            node.startHeartbeat();
            Thread t = new Thread(node, hostname);
            t.start();
            workerThreads.add(t);
        }

        while (!coordinator.isJobDone()) {
            TimeUnit.SECONDS.sleep(1);
        }

        System.out.println(coordinator.getMetrics());

        for (Thread t : workerThreads) {
            t.interrupt();
        }
        coordinator.shutdown();
    }

    private static void runGenerate(String[] args) throws Exception {
        String outputDir = args.length > 1 ? args[1] : "./input";
        int fileCount = args.length > 2 ? Integer.parseInt(args[2]) : 100;
        int wordsPerFile = args.length > 3 ? Integer.parseInt(args[3]) : 50;
        InputFileGenerator.generate(outputDir, fileCount, wordsPerFile);
    }

    private static void printUsage() {
        System.out.println("""
                MapReduce Usage:
                
                  Local (in-process, no RMI):
                    java Main local [inputDir] [nReduce] [numWorkers]
                
                  Distributed demo (RMI, single JVM):
                    java Main distributed [inputDir] [workDir] [nReduce] [numWorkers] [rmiPort]
                
                  Generate test input files:
                    java Main generate [outputDir] [fileCount] [wordsPerFile]
                
                  Production (separate terminals):
                    java CoordinatorServer <inputDir> <workDir> <nReduce> [rmiPort] [minWorkers]
                    java WorkerServer <coordinatorHost> [rmiPort] [hostname] [heartbeatMs]
                    java WorkerServer localhost 1099 worker-2
                    ...
                
                  Generate 200 files for scale test:
                    java Main generate ./input 200 100
                """);
    }

    static MapFunction wordCountMap = (filename, content) -> {
        List<KeyValue> kvs = new ArrayList<>();
        for (String word : content.split("\\s+")) {
            if (!word.isEmpty()) {
                kvs.add(new KeyValue(word, "1"));
            }
        }
        return kvs;
    };

    static ReduceFunction wordCountReduce = (key, values) -> String.valueOf(values.size());
}
