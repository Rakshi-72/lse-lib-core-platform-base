package com.lse.core.quarkus;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Explicitly opts a mutating Jakarta REST endpoint or resource out of mandatory {@code
 * Idempotency-Key} enforcement (ADR-006).
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface NonIdempotent {

  /** Concise reason why this mutating endpoint is safe without an idempotency key. */
  String reason() default "";
}
