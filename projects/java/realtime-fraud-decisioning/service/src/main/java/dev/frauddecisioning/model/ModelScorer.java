package dev.frauddecisioning.model;

import java.util.Map;

public interface ModelScorer {

    ModelResult score(Map<String, Double> features);

    String modelVersion();
}
