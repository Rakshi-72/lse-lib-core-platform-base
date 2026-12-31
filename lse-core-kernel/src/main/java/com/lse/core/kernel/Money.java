package com.lse.core.kernel;

import java.util.Currency;
import java.util.Objects;

/**
 * Immutable monetary value stored in minor currency units (e.g., INR paise).
 *
 * <p>Rejects null currencies, currency mismatches, and integer overflow.
 */
public record Money(long minorUnits, Currency currency) {

  public static final Currency INR = Currency.getInstance("INR");

  public Money {
    Objects.requireNonNull(currency, "currency must not be null");
  }

  public static Money ofInrPaise(long paise) {
    return new Money(paise, INR);
  }

  public static Money zero(Currency currency) {
    return new Money(0L, Objects.requireNonNull(currency, "currency must not be null"));
  }

  public Money requireSameCurrency(Money other) {
    Objects.requireNonNull(other, "other money must not be null");
    if (!currency.equals(other.currency)) {
      throw new IllegalArgumentException(
          "Currency mismatch: expected "
              + currency.getCurrencyCode()
              + " but got "
              + other.currency.getCurrencyCode());
    }
    return other;
  }

  public Money add(Money other) {
    requireSameCurrency(other);
    return new Money(Math.addExact(minorUnits, other.minorUnits), currency);
  }

  public Money subtract(Money other) {
    requireSameCurrency(other);
    return new Money(Math.subtractExact(minorUnits, other.minorUnits), currency);
  }

  public Money multiply(long factor) {
    return new Money(Math.multiplyExact(minorUnits, factor), currency);
  }

  public boolean isZero() {
    return minorUnits == 0L;
  }

  public boolean isPositive() {
    return minorUnits > 0L;
  }

  public boolean isNegative() {
    return minorUnits < 0L;
  }
}
