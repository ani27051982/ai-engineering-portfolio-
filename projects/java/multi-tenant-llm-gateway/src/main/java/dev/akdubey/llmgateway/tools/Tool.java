package dev.akdubey.llmgateway.tools;

/** A side-effect-free function the gateway may run on a model's behalf.
 *
 * @author Animesh Kumar Dubey
 */
public interface Tool {

    String name();

    String description();

    /** @throws IllegalArgumentException when the arguments are invalid */
    String execute(String arguments);
}
