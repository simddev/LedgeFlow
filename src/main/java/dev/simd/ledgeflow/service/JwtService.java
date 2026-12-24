package dev.simd.ledgeflow.service;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.crypto.SecretKey;
import java.util.Date;
import java.util.HexFormat;

@Service
public class JwtService {

    private static final Logger log = LoggerFactory.getLogger(JwtService.class);

    // The fallback in docker-compose.yml. It is a key from widely copied JWT tutorials, so anyone
    // who knows it can sign tokens that this app accepts.
    static final String COMPOSE_DEFAULT_SECRET = "404E635266556A586E3272357538782F413F4428472B4B6250645367566B5970";

    private final SecretKey signingKey;
    private final long expirationMs;

    public JwtService(
            @Value("${security.jwt.secret}") String secret,
            @Value("${security.jwt.expiration-ms}") long expirationMs) {
        if (COMPOSE_DEFAULT_SECRET.equalsIgnoreCase(secret)) {
            log.warn("JWT secret is the default from docker-compose.yml. Set JWT_SECRET in production.");
        }
        this.signingKey = Keys.hmacShaKeyFor(HexFormat.of().parseHex(secret));
        this.expirationMs = expirationMs;
    }

    public String generateToken(String username, String role) {
        return Jwts.builder()
                .subject(username)
                .claim("role", role)
                .issuedAt(new Date())
                .expiration(new Date(System.currentTimeMillis() + expirationMs))
                .signWith(signingKey)
                .compact();
    }

    /**
     * Parses and cryptographically verifies the token once, returning all claims.
     * Callers should extract subject, role, and expiry from the returned {@link Claims}
     * rather than calling individual extract methods, to avoid re-parsing.
     * Does not check revocation; tokens remain valid until expiry by design.
     */
    public Claims extractClaims(String token) {
        return Jwts.parser()
                .verifyWith(signingKey)
                .build()
                .parseSignedClaims(token)
                .getPayload();
    }
}
