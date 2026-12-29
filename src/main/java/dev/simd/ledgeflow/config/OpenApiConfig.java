package dev.simd.ledgeflow.config;

import io.swagger.v3.oas.annotations.OpenAPIDefinition;
import io.swagger.v3.oas.annotations.enums.SecuritySchemeType;
import io.swagger.v3.oas.annotations.info.Info;
import io.swagger.v3.oas.annotations.security.SecurityScheme;
import org.springframework.context.annotation.Configuration;

/**
 * Describes the API in the OpenAPI document that springdoc serves at {@code /v3/api-docs}, which the
 * Swagger UI at {@code /swagger-ui.html} renders. Controllers that need a login refer to the bearer
 * scheme declared here, so the UI sends the token from its Authorize dialog with their requests.
 */
@Configuration
@OpenAPIDefinition(info = @Info(title = "LedgeFlow API", version = "v1",
        description = "Account commands are published to Kafka and applied to the PostgreSQL read model by a "
                + "consumer, so a balance can take a moment to reflect a write. Register or log in, then "
                + "authorize with the returned token."))
@SecurityScheme(name = OpenApiConfig.BEARER_JWT, type = SecuritySchemeType.HTTP, scheme = "bearer", bearerFormat = "JWT")
public class OpenApiConfig {

    public static final String BEARER_JWT = "bearer-jwt";
}
