package com.lse.core.quarkus;

import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.ErrorCode;
import com.lse.core.kernel.ProblemDetail;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/** Maps {@link ProblemDetailException} and unexpected errors to RFC 9457 JSON responses. */
@Provider
public class ProblemDetailExceptionMapper implements ExceptionMapper<Throwable> {

  private static final Logger LOG = LoggerFactory.getLogger(ProblemDetailExceptionMapper.class);
  private static final Set<String> SKIPPED_HEADERS =
      Set.of(
          "content-type",
          "content-length",
          "transfer-encoding",
          CorrelationIdFilter.CORRELATION_HEADER.toLowerCase(Locale.ROOT));

  @Context UriInfo uriInfo;
  @Context HttpHeaders headers;

  @Override
  public Response toResponse(Throwable ex) {
    String instance = uriInfo != null ? uriInfo.getPath() : "";
    String traceId = resolveTraceId();
    if (ex instanceof ProblemDetailException pde) {
      ProblemDetail detail = pde.toProblemDetail(instance, traceId);
      return buildResponse(detail, traceId, null);
    }
    if (ex instanceof WebApplicationException wae && wae.getResponse() != null) {
      Response source = wae.getResponse();
      int status =
          source.getStatus() >= 100 && source.getStatus() <= 599 ? source.getStatus() : 500;
      String title =
          source.getStatusInfo() != null && source.getStatusInfo().getReasonPhrase() != null
              ? source.getStatusInfo().getReasonPhrase()
              : "HTTP " + status;
      String code = ("HTTP_" + status).toUpperCase(Locale.ROOT);
      String msg =
          wae.getMessage() != null && !wae.getMessage().isBlank() ? wae.getMessage() : title;
      ProblemDetail detail =
          new ProblemDetail(
              ErrorCode.TYPE_URI_BASE + "http-" + status,
              title,
              status,
              msg,
              instance,
              code,
              traceId);
      return buildResponse(detail, traceId, source);
    }
    LOG.error("Unhandled exception [traceId={}]", traceId, ex);
    ProblemDetail detail =
        ProblemDetail.of(
            CoreErrorCode.INTERNAL_ERROR, "Unexpected server error", instance, traceId);
    return buildResponse(detail, traceId, null);
  }

  private static Response buildResponse(ProblemDetail detail, String traceId, Response source) {
    Response.ResponseBuilder builder =
        Response.status(detail.status())
            .type(ProblemDetail.MEDIA_TYPE)
            .header(CorrelationIdFilter.CORRELATION_HEADER, traceId)
            .entity(detail);
    if (source != null && source.getHeaders() != null) {
      source
          .getHeaders()
          .forEach((name, values) -> {
            if (name != null
                && values != null
                && !SKIPPED_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
              for (Object v : values) {
                builder.header(name, v);
              }
            }
          });
    }
    return builder.build();
  }

  private String resolveTraceId() {
    String fromMdc = MDC.get(CorrelationIdFilter.MDC_CORRELATION_ID);
    if (fromMdc != null && !fromMdc.isBlank()) {
      return fromMdc;
    }
    if (headers != null) {
      String fromHeader = headers.getHeaderString(CorrelationIdFilter.CORRELATION_HEADER);
      if (fromHeader != null && !fromHeader.isBlank()) {
        return fromHeader.trim();
      }
    }
    return UUID.randomUUID().toString();
  }
}
