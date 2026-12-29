package dev.frauddecisioning.review;

import dev.frauddecisioning.security.Actor;

/**
 * Who decided a held payment.
 *
 * @param id   the account in Keycloak, which never changes; for a verdict from Kafka, the topic it came from
 * @param name the name the account had, or the one a case-management tool gave; null when it gave none
 *
 * @author Animesh Kumar Dubey
 */
public record Reviewer(String id, String name) {

    public static Reviewer of(Actor actor) {
        return new Reviewer(actor.id(), actor.name());
    }
}
