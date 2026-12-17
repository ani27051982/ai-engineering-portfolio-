package dev.frauddecisioning.model;

import java.util.Map;

/**
 * Interface for a model that scores a feature map and reports its model
 * version.
 *
 * @author Animesh Kumar Dubey
 */
public interface ModelScorer {

    ModelResult score(Map<String, Double> features);

    String modelVersion();
}
