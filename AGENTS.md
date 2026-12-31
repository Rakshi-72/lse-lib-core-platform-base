# AGENTS.md — `lse-lib-core-platform-base`

- **Purpose:** Technical primitives **only** for `core` microservices (`LSE-20`, `ADR-003`, `ADR-006`).
- **Strict boundary:** ZERO domain entities, ZERO business DTOs, ZERO cross-service table assumptions.
- **Language & style:** Java 25 (`records`, `sealed interface`, pattern matching). **NO Lombok** (enforced globally by `lse-service-parent`). Format with Spotless (`google-java-format`).
- **Linear isolation:** Track work in team **`LSE`** only (`LSE-20`). Never write bare `#N` in Linear descriptions/comments.
- **PRs:** Use `.github/pull_request_template.md` (`lse-change-manifest`). QA sign-off (`verification`) is optional for Java/lib repos.
