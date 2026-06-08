package com.protozoa;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.protozoa.jobs.WordCountMapper;
import com.protozoa.jobs.WordCountReducer;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class MapReduceEngine {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final MapFunction DEFAULT_MAP = new WordCountMapper();
    private static final ReduceFunction DEFAULT_REDUCE = new WordCountReducer();

    public static void executeMap(Work work) throws IOException {
        String content = Files.readString(Path.of(work.getFilename()));
        List<KeyValue> kva = DEFAULT_MAP.map(work.getFilename(), content);
        Path workDir = Path.of(work.getWorkDir());
        Files.createDirectories(workDir);

        for (int reduceId = 0; reduceId < work.getNReduce(); reduceId++) {
            String filename = String.format("mr-%d-%d", work.getFileIndex(), reduceId);
            Path temp = Files.createTempFile(workDir, filename, ".tmp");

            try (BufferedWriter writer = Files.newBufferedWriter(temp)) {
                for (KeyValue kv : kva) {
                    int hash = ihash(kv.getKey()) % work.getNReduce();
                    if (hash == reduceId) {
                        writer.write(MAPPER.writeValueAsString(kv));
                        writer.newLine();
                    }
                }
            }

            Files.move(temp, workDir.resolve(filename));
        }
    }

    public static void executeShuffle(Work work) throws IOException {
        Path workDir = Path.of(work.getWorkDir());
        Files.createDirectories(workDir);
        int reduceId = work.getFileIndex();
        List<KeyValue> intermediate = new ArrayList<>();

        for (int mapId = 0; mapId < work.getNMapWork(); mapId++) {
            Path partition = workDir.resolve(String.format("mr-%d-%d", mapId, reduceId));
            if (!Files.exists(partition)) {
                continue;
            }
            try (BufferedReader br = Files.newBufferedReader(partition)) {
                String line;
                while ((line = br.readLine()) != null) {
                    intermediate.add(MAPPER.readValue(line, KeyValue.class));
                }
            }
        }

        intermediate.sort(Comparator.comparing(KeyValue::getKey));

        String shuffledName = String.format("mr-shuffled-%d", reduceId);
        Path temp = Files.createTempFile(workDir, shuffledName, ".tmp");
        try (BufferedWriter writer = Files.newBufferedWriter(temp)) {
            for (KeyValue kv : intermediate) {
                writer.write(MAPPER.writeValueAsString(kv));
                writer.newLine();
            }
        }
        Files.move(temp, workDir.resolve(shuffledName));
    }

    public static void executeReduce(Work work) throws IOException {
        Path workDir = Path.of(work.getWorkDir());
        Files.createDirectories(workDir);
        int reduceId = work.getFileIndex();
        Path shuffled = workDir.resolve(String.format("mr-shuffled-%d", reduceId));

        List<KeyValue> intermediate = new ArrayList<>();
        if (Files.exists(shuffled)) {
            try (BufferedReader br = Files.newBufferedReader(shuffled)) {
                String line;
                while ((line = br.readLine()) != null) {
                    intermediate.add(MAPPER.readValue(line, KeyValue.class));
                }
            }
        }

        String outName = String.format("mr-out-%d", reduceId);
        Path temp = Files.createTempFile(workDir, outName, ".tmp");

        try (BufferedWriter writer = Files.newBufferedWriter(temp)) {
            int i = 0;
            while (i < intermediate.size()) {
                int j = i + 1;
                while (j < intermediate.size()
                        && intermediate.get(j).getKey().equals(intermediate.get(i).getKey())) {
                    j++;
                }

                List<String> values = new ArrayList<>();
                for (int k = i; k < j; k++) {
                    values.add(intermediate.get(k).getValue());
                }

                String output = DEFAULT_REDUCE.reduce(intermediate.get(i).getKey(), values);
                writer.write(intermediate.get(i).getKey() + " " + output);
                writer.newLine();
                i = j;
            }
        }

        Files.move(temp, workDir.resolve(outName));
    }

    private static int ihash(String key) {
        return Math.abs(key.hashCode()) & 0x7fffffff;
    }
}
