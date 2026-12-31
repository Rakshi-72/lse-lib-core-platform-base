package com.lse.core.quarkus;

import com.lse.core.kernel.CoreErrorCode;
import com.lse.core.kernel.ProblemDetail;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.util.UUID;
import org.slf4j.MDC;

/** Maps {@link ProblemDetailException} and unexpected errors to RFC 9457 JSON responses. */
@Provider
public class ProblemDetailExceptionMapper implements ExceptionMapper<Throwable> {

  @Context UriInfo uriInfo;
  @Context HttpHeaders headers;

  @Override
  public Response toResponse(Throwable ex) {
    String instance = uriInfo != null ? uriInfo.getPath() : "";
    String traceId = resolveTraceId();
    ProblemDetail detail =
        ex instanceof ProblemDetailException pde
            ? pde.toProblemDetail(instance, traceId)
            : ProblemDetail.of(
                CoreErrorCode.INTERNAL_ERROR, "Unexpected server error", instance, traceId);
    return Response.status(detail.status())
        .type(ProblemDetail.MEDIA_TYPE)
        .header(CorrelationIdFilter.CORRELATION_HEADER, traceId)
        .entity(detail)
        .build();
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
