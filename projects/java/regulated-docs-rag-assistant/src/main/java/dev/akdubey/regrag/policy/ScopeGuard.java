package dev.akdubey.regrag.policy;

import dev.akdubey.regrag.text.Tokenizer;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Out-of-scope check: a question with no term from the regulated payments lexicon (stemmed with the project's
 * tokenizer rules) is not about what the corpus covers ("What is the capital of France?"). Same lexicon as the
 * Python build. A question that passes may still be refused later for lack of evidence.
 *
 * @author Animesh Kumar Dubey
 */
public final class ScopeGuard {

    private static final String LEXICON = """
            account aml anti approval approve assurance audit authorisation authority backup bank
            beneficial board breach business card cardholder cdd chargeback client committee complaint compliance
            contract credit customer cyber data deadline debit deletion delete dispute diligence document edd erase
            escalation evidence exit firm fraud fraudster fund funds governance identity incident investigation kyc
            laundering ledger legal liability merchant monitoring money northwind notification notify officer
            ombudsman onboarding outsourcing outsource owner payment pep personal policy politically politician
            privacy procedure record redress refund regulator regulatory report reporting retention retain retained
            review risk sanction scheme screening security severity standard supervisory suspicious transaction
            transfer vendor verification verify vulnerable wealth contactless savings interest cryptocurrency custody
            staff employee hold chargebacks recording vulnerability outsourced verified reported deleted approved
            screened monitored disputed refunded""";

    public static final Set<String> DOMAIN_TERMS = Arrays.stream(LEXICON.split("\\s+"))
            .filter(w -> !w.isBlank()).map(Tokenizer::stem).collect(Collectors.toUnmodifiableSet());

    public boolean inScope(String question) {
        return Tokenizer.terms(question).stream().anyMatch(DOMAIN_TERMS::contains);
    }
}
