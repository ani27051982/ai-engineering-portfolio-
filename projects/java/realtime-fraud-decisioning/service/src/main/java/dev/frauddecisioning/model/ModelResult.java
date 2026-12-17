package dev.frauddecisioning.model;

import java.util.List;

/**
 * @param score   fraud probability in [0, 1]
 * @param reasons reason codes for the features that pushed the score up the most
 *
 * @author Animesh Kumar Dubey
 */
public record ModelResult(double score, List<String> reasons) {
}
