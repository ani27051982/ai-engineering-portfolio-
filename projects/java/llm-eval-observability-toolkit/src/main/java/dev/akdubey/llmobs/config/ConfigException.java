package dev.akdubey.llmobs.config;

/**
 * A setting or rule file the service cannot start with. The message names the variable, or the file and the field;
 * the process ends with exit code 2, like the command line does for bad input.
 *
 * @author Animesh Kumar Dubey
 */
public class ConfigException extends IllegalArgumentException {

    public static final int EXIT_CODE = 2;

    public ConfigException(String message) {
        super(message);
    }
}
