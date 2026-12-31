package com.lse.core.quarkus;

import jakarta.annotation.Priority;
import jakarta.ws.rs.Priorities;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.container.ContainerResponseFilter;
import jakarta.ws.rs.ext.Provider;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.MDC;

/** Propagates W3C {@code traceparent} and {@code X-Correlation-Id} into MDC and responses. */
@Provider
@Priority(Priorities.AUTHENTICATION - 100)
public class CorrelationIdFilter implements ContainerRequestFilter, ContainerResponseFilter {

  public static final String CORRELATION_HEADER = "X-Correlation-Id";
  public static final String TRACEPARENT_HEADER = "traceparent";
  public static final String MDC_CORRELATION_ID = "correlationId";
  public static final String MDC_TRACE_ID = "traceId";

  private static final Pattern TRACEPARENT_RE =
      Pattern.compile("^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$");

  public static String extractTraceId(String traceparent) {
    if (traceparent == null || traceparent.isBlank()) {
      return null;
    }
    Matcher m = TRACEPARENT_RE.matcher(traceparent.trim().toLowerCase(java.util.Locale.ROOT));
    if (!m.matches()) {
      return null;
    }
    String version = m.group(1);
    String traceId = m.group(2);
    String parentId = m.group(3);
    if (version.equals("ff")
        || traceId.equals("00000000000000000000000000000000")
        || parentId.equals("0000000000000000")) {
      return null;
    }
    return traceId;
  }

  public static String resolveCorrelationId(String correlationHeader, String traceparentHeader) {
    if (correlationHeader != null && !correlationHeader.isBlank()) {
      return correlationHeader.trim();
    }
    String traceId = extractTraceId(traceparentHeader);
    return traceId != null ? traceId : UUID.randomUUID().toString();
  }

  @Override
  public void filter(ContainerRequestContext requestContext) {
    String traceparent = requestContext.getHeaderString(TRACEPARENT_HEADER);
    String traceId = extractTraceId(traceparent);
    String correlationId =
        resolveCorrelationId(requestContext.getHeaderString(CORRELATION_HEADER), traceparent);
    MDC.put(MDC_CORRELATION_ID, correlationId);
    if (traceId != null) {
      MDC.put(MDC_TRACE_ID, traceId);
    }
    requestContext.setProperty(MDC_CORRELATION_ID, correlationId);
  }

  @Override
  public void filter(
      ContainerRequestContext requestContext, ContainerResponseContext responseContext) {
    Object cid = requestContext.getProperty(MDC_CORRELATION_ID);
    if (cid instanceof String s && !s.isBlank()) {
      responseContext.getHeaders().putSingle(CORRELATION_HEADER, s);
    }
    MDC.remove(MDC_CORRELATION_ID);
    MDC.remove(MDC_TRACE_ID);
  }
}
