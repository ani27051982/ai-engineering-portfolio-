package dev.akdubey.ledger.support;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Golden files for the regression tests. {@code mvn -B verify -Dgolden.update=true} (or {@code make golden-update})
 * rewrites them from the current code instead of comparing; review the diff before committing it.
 *
 * @author Animesh Kumar Dubey
 */
public final class Golden {

    private Golden() {
    }

    public static boolean updating() {
        return Boolean.getBoolean("golden.update");
    }

    public static Path goldenDir() {
        return Path.of(System.getProperty("golden.dir", "src/test/resources/golden"));
    }

    public static Path dataDir() {
        return Path.of(System.getProperty("data.dir", "../data"));
    }

    /** Compares {@code actual} with the file (or writes it when updating). */
    public static void check(Path file, String actual) {
        try {
            if (updating()) {
                Files.createDirectories(file.getParent());
                Files.writeString(file, actual, StandardCharsets.UTF_8);
                return;
            }
            assertThat(file).as("golden file %s is missing; run mvn -B verify -Dgolden.update=true", file).exists();
            assertThat(actual).as("output differs from %s; if the change is intended, regenerate with"
                    + " mvn -B verify -Dgolden.update=true and review the diff", file)
                    .isEqualTo(Files.readString(file, StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static byte[] read(Path file) {
        try {
            return Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
