package com.protozoa.rmi;

public class WorkerServer {

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            printUsage();
            System.exit(1);
        }

        String coordinatorHost = args[0];
        int registryPort = args.length > 1 ? Integer.parseInt(args[1]) : 1099;
        String hostname = args.length > 2 ? args[2] : "worker-" + System.currentTimeMillis() % 10000;
        long heartbeatMs = args.length > 3 ? Long.parseLong(args[3]) : 3000;

        WorkerNode worker = new WorkerNode(coordinatorHost, registryPort, hostname, heartbeatMs);
        worker.connect();
        worker.startHeartbeat();

        Runtime.getRuntime().addShutdownHook(new Thread(worker::shutdown));

        System.out.println("[WorkerServer] Running. Press Ctrl+C to stop.");
        worker.run();
    }

    private static void printUsage() {
        System.out.println("Usage: WorkerServer <coordinatorHost> [registryPort] [hostname] [heartbeatMs]");
        System.out.println("  Example: WorkerServer localhost 1099 worker-1 3000");
    }
}
