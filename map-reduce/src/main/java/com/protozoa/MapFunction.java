package com.protozoa;


import java.util.List;

@FunctionalInterface
public interface MapFunction {

    List<KeyValue> map(
            String filename,
            String content
    );
}
