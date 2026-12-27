package dev.akdubey.ledger.ledger;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Account ids are derived from code and currency, so the same account has the same id in every store and every
 * environment, and the migration that seeds the system accounts (V2) computes exactly the same ids in SQL.
 *
 * @author Animesh Kumar Dubey
 */
public final class AccountIds {

    public static final String CASH_CLEARING = "cash:clearing";
    public static final String BANK_SETTLEMENT = "bank:settlement";
    public static final String REVENUE_FEES = "revenue:fees";
    public static final String AUTH_HOLDS = "auth:holds";
    public static final String AUTH_RECEIVABLE = "auth:receivable";

    /** Codes of the merchants' payable accounts; only the service creates them. */
    public static final String MERCHANT_PREFIX = "merchant:";

    private AccountIds() {
    }

    /** {@code acc_} plus the first 20 hex digits of sha256("code|currency"). */
    public static String of(String code, CurrencyCode currency) {
        return "acc_" + sha256Hex(code + "|" + currency.name()).substring(0, 20);
    }

    public static String merchantCode(String merchantId) {
        return MERCHANT_PREFIX + merchantId;
    }

    public static String sha256Hex(String value) {
        return HexFormat.of().formatHex(sha256(value.getBytes(StandardCharsets.UTF_8)));
    }

    public static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by the JDK", e);
        }
    }
}
