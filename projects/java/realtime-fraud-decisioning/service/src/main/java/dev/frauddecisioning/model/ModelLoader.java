package dev.frauddecisioning.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;

/**
 * Loads and validates the exported fraud model JSON from a Spring resource
 * location.
 *
 * @author Animesh Kumar Dubey
 */
public final class ModelLoader {

    private ModelLoader() {
    }

    /** Loads a model from a Spring resource location such as {@code classpath:model/fraud_model.json} or {@code file:/models/x.json}. */
    public static FraudModel load(ResourceLoader resourceLoader, ObjectMapper mapper, String location) {
        Resource resource = resourceLoader.getResource(location);
        if (!resource.exists()) {
            throw new IllegalStateException("Model not found at " + location + ". Run: python3 training/train.py");
        }
        try (InputStream in = resource.getInputStream()) {
            return mapper.readValue(in, FraudModel.class).validate();
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read model at " + location, e);
        }
    }
}
