package dev.akdubey.regrag.corpus;

import dev.akdubey.regrag.text.Sentences;
import java.util.ArrayList;
import java.util.List;

/**
 * Section-aware chunking as the shared specification defines it. A section of at most {@code maxWords} words
 * (whitespace separated) is one chunk. A longer section is packed sentence by sentence into chunks of at most
 * {@code maxWords} words, and the last {@code overlapSentences} sentences of a chunk open the next one. A chunk
 * never crosses a section, so a citation always names exactly one section. Chunks are numbered from 1.
 *
 * @author Animesh Kumar Dubey
 */
public final class Chunker {

    private final int maxWords;
    private final int overlapSentences;

    public Chunker(int maxWords, int overlapSentences) {
        if (maxWords < 20 || overlapSentences < 0) {
            throw new IllegalArgumentException("need maxWords >= 20 and overlapSentences >= 0");
        }
        this.maxWords = maxWords;
        this.overlapSentences = overlapSentences;
    }

    public List<Chunk> chunk(CorpusDocument document) {
        DocumentMeta meta = document.meta();
        List<Chunk> chunks = new ArrayList<>();
        for (Section section : document.sections()) {
            List<String> texts = pack(section.text());
            for (int i = 0; i < texts.size(); i++) {
                int n = i + 1;
                chunks.add(new Chunk(Chunk.id(meta.docId(), meta.version(), section.number(), n), meta.docId(),
                        meta.version(), section.number(), n, meta.title(), section.heading(), texts.get(i),
                        meta.effectiveDate()));
            }
        }
        return chunks;
    }

    List<String> pack(String body) {
        List<String> sentences = Sentences.split(body);
        if (Sentences.wordCount(body) <= maxWords) {
            return List.of(String.join(" ", sentences));
        }
        List<List<String>> chunks = new ArrayList<>();
        List<String> current = new ArrayList<>();
        for (String sentence : sentences) {
            if (!current.isEmpty() && words(current, sentence) > maxWords) {
                chunks.add(current);
                List<String> keep = overlapSentences == 0 ? List.of()
                        : current.subList(Math.max(0, current.size() - overlapSentences), current.size());
                // Never let the overlap alone fill the next chunk.
                if (words(keep, sentence) > maxWords) {
                    keep = List.of();
                }
                current = new ArrayList<>(keep);
            }
            current.add(sentence);
        }
        if (!current.isEmpty()) {
            chunks.add(current);
        }
        return chunks.stream().map(c -> String.join(" ", c)).toList();
    }

    private static int words(List<String> sentences, String next) {
        List<String> all = new ArrayList<>(sentences);
        all.add(next);
        return Sentences.wordCount(String.join(" ", all));
    }

    public int maxWords() {
        return maxWords;
    }

    public int overlapSentences() {
        return overlapSentences;
    }
}
