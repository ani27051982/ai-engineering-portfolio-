package dev.akdubey.llmobs.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Reads the files shared with the Python implementation ({@code schemas/}, {@code config/}, {@code data/}) by
 * their project-relative path. With {@code LLMOBS_HOME} (or the system property {@code llmobs.home}) set, the
 * file is read from that directory, so an operator can change prices or alert rules without a rebuild;
 * otherwise from the copy packaged on the classpath.
 *
 * @author Animesh Kumar Dubey
 */
public final class SharedFiles {

    private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory());
    private static final ObjectMapper JSON = new ObjectMapper();

    private SharedFiles() {
    }

    public static String read(String relativePath) {
        String home = System.getProperty("llmobs.home", System.getenv("LLMOBS_HOME"));
        if (home != null && !home.isBlank()) {
            Path p = Path.of(home).resolve(relativePath);
            if (Files.isReadable(p)) {
                try {
                    return Files.readString(p, StandardCharsets.UTF_8);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        try (InputStream in = SharedFiles.class.getResourceAsStream("/" + relativePath)) {
            if (in == null) {
                throw new IllegalStateException("shared file not found on the classpath: " + relativePath);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static JsonNode yaml(String relativePath) {
        try {
            return YAML.readTree(read(relativePath));
        } catch (IOException e) {
            throw new IllegalStateException("cannot parse " + relativePath + ": " + e.getMessage(), e);
        }
    }

    public static JsonNode json(String relativePath) {
        try {
            return JSON.readTree(read(relativePath));
        } catch (IOException e) {
            throw new IllegalStateException("cannot parse " + relativePath + ": " + e.getMessage(), e);
        }
    }
}
