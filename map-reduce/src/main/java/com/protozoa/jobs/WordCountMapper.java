package com.protozoa.jobs;

import com.protozoa.KeyValue;
import com.protozoa.MapFunction;

import java.util.ArrayList;
import java.util.List;

public class WordCountMapper implements MapFunction {

    @Override
    public List<KeyValue> map(String filename, String content) {
        List<KeyValue> kvs = new ArrayList<>();
        for (String word : content.split("\\s+")) {
            if (!word.isEmpty()) {
                kvs.add(new KeyValue(word.toLowerCase(), "1"));
            }
        }
        return kvs;
    }
}
