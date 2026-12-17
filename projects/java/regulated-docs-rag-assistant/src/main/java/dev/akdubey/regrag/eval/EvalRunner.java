package dev.akdubey.regrag.eval;

import dev.akdubey.regrag.pipeline.AskOutcome;
import dev.akdubey.regrag.pipeline.Citation;
import dev.akdubey.regrag.pipeline.EngineSettings;
import dev.akdubey.regrag.pipeline.RagEngine;
import dev.akdubey.regrag.retrieval.RankedChunk;
import dev.akdubey.regrag.retrieval.RetrievalMode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs the golden set through an engine and computes every metric of {@code data/SPEC.md}: retrieval metrics for
 * the three modes (the ablation), answer metrics on the configured ask path, refusal metrics and latency. The
 * report is a plain ordered map so it serialises to the same JSON shape the README and the UI read.
 *
 * @author Animesh Kumar Dubey
 */
public final class EvalRunner {

    private static final Logger log = LoggerFactory.getLogger(EvalRunner.class);
    public static final int[] KS = {1, 3, 5, 10};

    private EvalRunner() {
    }

    public static Map<String, Object> run(RagEngine engine, List<GoldenItem> items, int k, String configName) {
        long started = System.nanoTime();
        EngineSettings s = engine.settings();
        List<GoldenItem> answerable = items.stream().filter(GoldenItem::answerable).toList();

        Map<String, Object> retrieval = new LinkedHashMap<>();
        Map<String, List<String>> topIds = new LinkedHashMap<>();
        for (RetrievalMode mode : RetrievalMode.values()) {
            double[] recall = new double[KS.length];
            double[] precision = new double[KS.length];
            double mrr = 0;
            double ndcg = 0;
            for (GoldenItem item : answerable) {
                List<String> ranked = engine.search(item.question(), mode, 10, item.asOf()).stream()
                        .map(r -> r.chunk().chunkId()).toList();
                Set<String> rel = Set.copyOf(item.expectedChunkIds());
                for (int i = 0; i < KS.length; i++) {
                    recall[i] += Metrics.recallAtK(ranked, rel, KS[i]);
                    precision[i] += Metrics.precisionAtK(ranked, rel, KS[i]);
                }
                mrr += Metrics.reciprocalRank(ranked, rel, 10);
                ndcg += Metrics.ndcgAtK(ranked, rel, 10);
                if (mode == s.askMode()) {
                    topIds.put(item.id(), ranked.subList(0, Math.min(k, ranked.size())));
                }
            }
            int n = Math.max(1, answerable.size());
            Map<String, Object> m = new LinkedHashMap<>();
            for (int i = 0; i < KS.length; i++) {
                m.put("recall@" + KS[i], Metrics.round4(recall[i] / n));
            }
            for (int i = 0; i < KS.length; i++) {
                m.put("precision@" + KS[i], Metrics.round4(precision[i] / n));
            }
            m.put("mrr", Metrics.round4(mrr / n));
            m.put("ndcg@10", Metrics.round4(ndcg / n));
            retrieval.put(mode.wire(), m);
        }

        int citedTotal = 0;
        int citedRelevant = 0;
        int relevantOfAnswered = 0;
        int relevantCited = 0;
        int finalSentences = 0;
        int finalCovered = 0;
        int preSentences = 0;
        int preUnsupported = 0;
        int residualUnsupported = 0;
        int refusedUnanswerable = 0;
        int refusedTotal = 0;
        int reasonCorrect = 0;
        int falseRefusals = 0;
        int keyFacts = 0;
        int keyFactsFound = 0;
        int unanswerable = 0;
        List<Double> latencies = new ArrayList<>();
        List<Map<String, Object>> perQuestion = new ArrayList<>();
        for (GoldenItem item : items) {
            long t0 = System.nanoTime();
            AskOutcome o = engine.ask(item.question(), item.asOf());
            double ms = (System.nanoTime() - t0) / 1e6;
            latencies.add(ms);
            Set<String> rel = Set.copyOf(item.expectedChunkIds());
            int unsupportedPre = (int) o.draft().stream().filter(c -> !c.supported()).count();
            int unsupportedFinal = (int) o.kept().stream().filter(c -> !c.supported()).count();
            preSentences += o.draft().size();
            preUnsupported += unsupportedPre;
            residualUnsupported += unsupportedFinal;
            if (o.refused()) {
                refusedTotal++;
            }
            List<String> found = new ArrayList<>();
            if (!item.answerable()) {
                unanswerable++;
                if (o.refused()) {
                    refusedUnanswerable++;
                    if (o.refusalReason().name().equals(item.expectedRefusal())) {
                        reasonCorrect++;
                    }
                }
            } else {
                keyFacts += item.keyFacts().size();
                if (o.refused()) {
                    falseRefusals++;
                } else {
                    String answer = o.answer().toLowerCase(Locale.ROOT);
                    for (String fact : item.keyFacts()) {
                        if (answer.contains(fact.toLowerCase(Locale.ROOT))) {
                            found.add(fact);
                        }
                    }
                    keyFactsFound += found.size();
                    Set<String> cited = new HashSet<>();
                    for (Citation c : o.citations()) {
                        cited.add(c.chunkId());
                    }
                    citedTotal += cited.size();
                    citedRelevant += (int) cited.stream().filter(rel::contains).count();
                    relevantOfAnswered += rel.size();
                    relevantCited += (int) rel.stream().filter(cited::contains).count();
                }
            }
            if (!o.refused()) {
                finalSentences += o.kept().size();
                finalCovered += (int) o.kept().stream().filter(c -> !c.validChunkIds().isEmpty()).count();
            }
            Map<String, Object> q = new LinkedHashMap<>();
            q.put("id", item.id());
            q.put("question", o.questionForAudit());
            q.put("answerable", item.answerable());
            q.put("refused", o.refused());
            q.put("refusal_reason", o.refused() ? o.refusalReason().name() : null);
            q.put("expected_refusal", item.expectedRefusal());
            q.put("correct", item.answerable() ? !o.refused() && found.size() == item.keyFacts().size()
                    : o.refused() && o.refusalReason().name().equals(item.expectedRefusal()));
            q.put("expected_chunk_ids", item.expectedChunkIds());
            q.put("retrieved_chunk_ids", topIds.getOrDefault(item.id(), o.retrieval().stream()
                    .map((RankedChunk r) -> r.chunk().chunkId()).toList()));
            q.put("cited_chunk_ids", o.citations().stream().map(Citation::chunkId).toList());
            q.put("key_facts_found", found.size() + "/" + item.keyFacts().size());
            q.put("sentences_pre", o.draft().size());
            q.put("unsupported_pre", unsupportedPre);
            q.put("sentences_final", o.refused() ? 0 : o.kept().size());
            q.put("unsupported_final", unsupportedFinal);
            q.put("answer", o.refused() ? null : o.answer());
            perQuestion.add(q);
        }

        Map<String, Object> answer = new LinkedHashMap<>();
        answer.put("citation_precision", Metrics.round4(Metrics.ratio(citedRelevant, citedTotal)));
        answer.put("citation_recall", Metrics.round4(Metrics.ratio(relevantCited, relevantOfAnswered)));
        answer.put("citation_coverage", Metrics.round4(Metrics.ratio(finalCovered, finalSentences)));
        answer.put("hallucination_rate_pre", Metrics.round4(Metrics.ratio(preUnsupported, preSentences)));
        answer.put("hallucination_rate_residual", Metrics.round4(Metrics.ratio(residualUnsupported, finalSentences)));
        answer.put("refusal_recall", Metrics.round4(Metrics.ratio(refusedUnanswerable, unanswerable)));
        answer.put("refusal_precision", Metrics.round4(Metrics.ratio(refusedUnanswerable, refusedTotal)));
        answer.put("refusal_reason_accuracy", Metrics.round4(Metrics.ratio(reasonCorrect, unanswerable)));
        answer.put("false_refusal_rate", Metrics.round4(Metrics.ratio(falseRefusals, answerable.size())));
        answer.put("key_fact_recall", Metrics.round4(Metrics.ratio(keyFactsFound, keyFacts)));

        Map<String, Object> counts = new LinkedHashMap<>();
        counts.put("items", items.size());
        counts.put("answerable", answerable.size());
        counts.put("unanswerable", unanswerable);
        counts.put("answered", items.size() - refusedTotal);
        counts.put("refused", refusedTotal);
        counts.put("sentences_pre", preSentences);
        counts.put("unsupported_pre", preUnsupported);
        counts.put("sentences_final", finalSentences);
        counts.put("unsupported_final", residualUnsupported);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("name", configName);
        config.put("ask_mode", s.askMode().wire());
        config.put("generator", engine.generator().name());
        config.put("citation_check", s.citationCheck());
        config.put("embedder", engine.embedder().name());
        config.put("k", k);
        config.put("answer_top_n", s.answerTopN());
        config.put("min_support", s.minSupport());
        config.put("citation_support", s.citationSupport());

        Map<String, Object> latency = new LinkedHashMap<>();
        latency.put("p50", Metrics.round4(Metrics.percentile(latencies, 50)));
        latency.put("p95", Metrics.round4(Metrics.percentile(latencies, 95)));

        Map<String, Object> report = new LinkedHashMap<>();
        report.put("implementation", "java");
        report.put("config", config);
        report.put("corpus_version", engine.corpus().version());
        report.put("counts", counts);
        report.put("retrieval", retrieval);
        report.put("answer", answer);
        report.put("latency_ms", latency);
        report.put("per_question", perQuestion);
        log.info("eval finished: config={} items={} recall@5={} hallucination_pre={} residual={} took_ms={}",
                configName, items.size(), ((Map<?, ?>) retrieval.get(s.askMode().wire())).get("recall@5"),
                answer.get("hallucination_rate_pre"), answer.get("hallucination_rate_residual"),
                (System.nanoTime() - started) / 1_000_000);
        return report;
    }
}
