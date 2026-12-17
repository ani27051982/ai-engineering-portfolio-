package dev.akdubey.regrag.corpus;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads every {@code *.md} file of a corpus folder (not recursive), in file name order so ingest is
 * reproducible.
 *
 * @author Animesh Kumar Dubey
 */
public final class CorpusLoader {

    private static final Logger log = LoggerFactory.getLogger(CorpusLoader.class);

    private CorpusLoader() {
    }

    public static List<CorpusDocument> loadFolder(Path folder) {
        if (!Files.isDirectory(folder)) {
            throw new CorpusException("corpus folder not found: " + folder.toAbsolutePath());
        }
        List<CorpusDocument> documents = new ArrayList<>();
        try (Stream<Path> files = Files.list(folder)) {
            for (Path file : files.filter(p -> p.getFileName().toString().endsWith(".md")).sorted().toList()) {
                String text = Files.readString(file, StandardCharsets.UTF_8);
                documents.add(MarkdownDocumentParser.parse(text, file.getFileName().toString()));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read corpus folder " + folder, e);
        }
        log.info("corpus folder read: folder={} documents={}", folder, documents.size());
        return documents;
    }
}
