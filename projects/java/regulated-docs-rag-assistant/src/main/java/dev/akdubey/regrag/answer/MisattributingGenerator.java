package dev.akdubey.regrag.answer;

import dev.akdubey.regrag.retrieval.RankedChunk;
import java.util.List;

/**
 * Degraded stand-in used only by the eval's degraded configuration: it picks the same sentences as
 * {@link ExtractiveGenerator} but cites the top ranked chunk for all of them, wherever they came from. Real models
 * show this failure (citation drift); it lets the eval show what the citation checker catches, and lets the CI
 * gate fail on purpose.
 *
 * @author Animesh Kumar Dubey
 */
public final class MisattributingGenerator extends ExtractiveGenerator {

    @Override
    public String name() {
        return "misattributing-stand-in";
    }

    @Override
    protected List<AnswerSentence> cite(List<Candidate> picked, List<RankedChunk> hits) {
        Marker top = new Marker(hits.getFirst().chunk().docId(), hits.getFirst().chunk().section());
        return picked.stream().map(c -> new AnswerSentence(c.sentence(), List.of(top))).toList();
    }
}
