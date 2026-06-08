package com.protozoa.util;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;

public class InputFileGenerator {

    private static final String[] WORDS = {
            "hello", "world", "map", "reduce", "distributed", "system",
            "java", "rmi", "worker", "coordinator", "shuffle", "partition",
            "data", "compute", "parallel", "cluster", "task", "file"
    };

    public static void generate(String outputDir, int fileCount, int wordsPerFile) throws IOException {
        Path dir = Path.of(outputDir);
        Files.createDirectories(dir);

        Random random = new Random(42);

        for (int i = 0; i < fileCount; i++) {
            StringBuilder sb = new StringBuilder();
            for (int w = 0; w < wordsPerFile; w++) {
                if (w > 0) {
                    sb.append(' ');
                }
                sb.append(WORDS[random.nextInt(WORDS.length)]);
            }
            Path file = dir.resolve(String.format("input-%05d.txt", i));
            Files.writeString(file, sb.toString());
        }

        System.out.println("Generated " + fileCount + " files in " + dir.toAbsolutePath());
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 2) {
            System.out.println("Usage: InputFileGenerator <outputDir> <fileCount> [wordsPerFile]");
            System.out.println("  Example: InputFileGenerator ./input 200 100");
            System.exit(1);
        }

        String outputDir = args[0];
        int fileCount = Integer.parseInt(args[1]);
        int wordsPerFile = args.length > 2 ? Integer.parseInt(args[2]) : 50;

        generate(outputDir, fileCount, wordsPerFile);
    }
}
