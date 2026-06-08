package com.protozoa.jobs;

import com.protozoa.ReduceFunction;

import java.util.List;

public class WordCountReducer implements ReduceFunction {

    @Override
    public String reduce(String key, List<String> values) {
        return String.valueOf(values.size());
    }
}
