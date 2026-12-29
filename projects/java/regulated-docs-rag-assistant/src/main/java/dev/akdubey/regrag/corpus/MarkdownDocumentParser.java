package dev.akdubey.regrag.corpus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parses a controlled document in markdown as the shared specification ({@code data/SPEC.md}) defines it: a
 * front matter block between two {@code ---} lines with one {@code key: value} per line, then headings. A
 * numbered heading ({@code ##} to {@code ######}, a section number such as {@code 4} or {@code 4.2}, the
 * heading text) with body text is a section. Text under an unnumbered heading (the {@code #} title and the line
 * after it) is the preamble and is not indexed, because nothing can cite it by section.
 *
 * @author Animesh Kumar Dubey
 */
public final class MarkdownDocumentParser {

    private static final Pattern FRONT = Pattern.compile("\\A---\\s*\\n(.*?)\\n---\\s*\\n", Pattern.DOTALL);
    private static final Pattern HEADING = Pattern.compile("^(#{2,6})\\s+(\\d+(?:\\.\\d+)*)\\s+(.+?)\\s*$");
    private static final Pattern DOC_ID = Pattern.compile("^[a-z0-9][a-z0-9-]{1,79}$");
    private static final Pattern VERSION = Pattern.compile("^\\d+(?:\\.\\d+){0,2}$");
    private static final List<String> REQUIRED = List.of("doc_id", "title", "version", "effective_date", "owner");

    private MarkdownDocumentParser() {
    }

    public static CorpusDocument parse(String markdown, String source) {
        String text = markdown.startsWith("\uFEFF") ? markdown.substring(1) : markdown;
        text = text.replace("\r\n", "\n");
        Matcher front = FRONT.matcher(text);
        if (!front.find()) {
            throw new CorpusException(source + ": document has no front matter block");
        }
        Map<String, String> fm = new LinkedHashMap<>();
        int number = 1; // the opening --- is line 1
        for (String line : front.group(1).split("\n")) {
            number++;
            if (line.isBlank()) {
                continue;
            }
            int colon = line.indexOf(':');
            if (colon < 0) {
                throw new CorpusException(source + ": front matter line " + number + " is not key: value");
            }
            fm.put(line.substring(0, colon).strip(), line.substring(colon + 1).strip());
        }
        List<String> missing = REQUIRED.stream().filter(k -> fm.getOrDefault(k, "").isEmpty()).toList();
        if (!missing.isEmpty()) {
            throw new CorpusException(source + ": front matter is missing " + String.join(", ", missing));
        }
        if (!DOC_ID.matcher(fm.get("doc_id")).matches()) {
            throw new CorpusException(source + ": doc_id must be lower case letters, digits and hyphens");
        }
        if (!VERSION.matcher(fm.get("version")).matches()) {
            throw new CorpusException(source + ": version must look like 1, 1.2 or 1.2.3");
        }
        LocalDate effective;
        try {
            effective = LocalDate.parse(fm.get("effective_date"));
        } catch (DateTimeParseException e) {
            throw new CorpusException(source + ": effective_date must be YYYY-MM-DD");
        }
        String supersedes = fm.getOrDefault("supersedes", "");
        DocumentMeta meta = new DocumentMeta(fm.get("doc_id"), fm.get("title"), fm.get("version"), effective,
                fm.get("owner"), supersedes.isEmpty() ? null : supersedes, source);
        List<Section> sections = sections(text.substring(front.end()), source);
        if (sections.isEmpty()) {
            throw new CorpusException(source + ": document has no numbered sections with text");
        }
        return new CorpusDocument(meta, sections, sha256(markdown), markdown);
    }

    static List<Section> sections(String body, String source) {
        List<Section> sections = new ArrayList<>();
        String number = null;
        String heading = null;
        List<String> lines = new ArrayList<>();
        for (String line : body.split("\n", -1)) {
            Matcher h = HEADING.matcher(line);
            if (h.matches()) {
                flush(sections, number, heading, lines);
                number = h.group(2);
                heading = h.group(3);
                lines = new ArrayList<>();
            } else if (line.startsWith("#")) {
                // An unnumbered heading (the title) ends the previous section and starts the preamble.
                flush(sections, number, heading, lines);
                number = null;
                heading = null;
                lines = new ArrayList<>();
            } else {
                lines.add(line);
            }
        }
        flush(sections, number, heading, lines);
        Set<String> seen = new HashSet<>();
        for (Section s : sections) {
            if (!seen.add(s.number())) {
                throw new CorpusException(source + ": duplicate section number " + s.number());
            }
        }
        return sections;
    }

    private static void flush(List<Section> sections, String number, String heading, List<String> lines) {
        if (number == null) {
            return;
        }
        // Line breaks are kept: the sentence splitter needs paragraphs and list items.
        String text = String.join("\n", lines).strip();
        if (!text.isEmpty()) {
            sections.add(new Section(number, heading, text));
        }
    }

    static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
