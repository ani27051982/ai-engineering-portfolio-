package dev.akdubey.regrag.corpus;

/**
 * One numbered section of a document ("2.1 Customer due diligence records") with the body text that sits
 * directly under its heading. Text under a sub-heading belongs to the sub-section, not to the parent.
 *
 * @author Animesh Kumar Dubey
 */
public record Section(String number, String heading, String text) {
}
