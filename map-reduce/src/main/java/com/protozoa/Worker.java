package com.protozoa;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class Worker {

    private final Coordinator coordinator;

    private final ObjectMapper mapper = new ObjectMapper();

    public Worker(Coordinator coordinator) {
        this.coordinator = coordinator;
    }

    public void start(MapFunction mapf, ReduceFunction reducef) {
        while (true) {
            WorkReply reply = callGetWork();

            if (!reply.isHasWork()) {

                try {
                    TimeUnit.SECONDS.sleep(3);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                continue;
            }

            Work work = reply.getWork();

            switch (work.getWorkType()) {

                case MAP:
                    doMapWork(work, mapf, reply.getTerm());
                    break;

                case REDUCE:
                    doReduceWork(work, reducef, reply.getTerm());
                    break;
            }
        }
    }

    private void doMapWork( Work work, MapFunction mapf, int term ) throws RuntimeException {

        try {

            String content = Files.readString(Path.of(work.getFilename()));

            List<KeyValue> kva = mapf.map(work.getFilename(), content);

            for (int reduceId = 0; reduceId < work.getNReduce(); reduceId++) {

                String filename = String.format("mr-%d-%d", work.getFileIndex(), reduceId);

                File temp = File.createTempFile(filename, ".tmp");

                try (BufferedWriter writer = new BufferedWriter(new FileWriter(temp))) {

                    for (KeyValue kv : kva) {

                        int hash = ihash(kv.getKey()) % work.getNReduce();

                        if (hash == reduceId) {

                            String json = mapper.writeValueAsString(kv);
                            writer.write(json);
                            writer.newLine();
                        }
                    }
                }

                File target = new File(filename);

                temp.renameTo(target);
            }

            callReport(work, term);

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void doReduceWork(Work work, ReduceFunction reducef, int term) {

        try {

            List<KeyValue> intermediate = new ArrayList<>();

            int reduceId = work.getFileIndex();

            for (int mapId = 0; mapId < work.getNMapWork(); mapId++) {

                String filename = String.format("mr-%d-%d", mapId, reduceId);

                File file = new File(filename);

                if (!file.exists()) {
                    continue;
                }

                try (BufferedReader br = new BufferedReader(new FileReader(file))) {

                    String line;

                    while ((line = br.readLine()) != null) {

                        KeyValue kv = mapper.readValue(line, KeyValue.class);

                        intermediate.add(kv);
                    }
                }
            }

            intermediate.sort(Comparator.comparing(KeyValue::getKey));

            String outName = String.format("mr-out-%d", reduceId);

            File temp = File.createTempFile(outName, ".tmp");

            try (BufferedWriter writer = new BufferedWriter(new FileWriter(temp))) {

                int i = 0;

                while (i < intermediate.size()) {

                    int j = i + 1;

                    while (j < intermediate.size()
                            && intermediate.get(j).getKey()
                                            .equals(intermediate.get(i).getKey())) {
                        j++;
                    }

                    List<String> values = new ArrayList<>();

                    for (int k = i; k < j; k++) {

                        values.add(intermediate.get(k).getValue());
                    }

                    String output = reducef.reduce(intermediate.get(i).getKey(), values);

                    writer.write(intermediate.get(i).getKey() + " " + output);

                    writer.newLine();

                    i = j;
                }
            }

            temp.renameTo(new File(outName));

            callReport(work, term);

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void callReport(Work work, int term) {

        ReportArgs args = new ReportArgs(work,term);

        ReportReply reply = new ReportReply();

        coordinator.callReport( args, reply);
    }

    private WorkReply callGetWork() {

        WorkReply reply = new WorkReply();

        coordinator.callGetWork(new WorkArgs(), reply);

        return reply;
    }

    private int ihash(String key) {

        return Math.abs(
                key.hashCode()
        ) & 0x7fffffff;
    }
}
