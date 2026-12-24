package com.marketdata.bss;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.stream.Stream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.web.filter.OncePerRequestFilter;

@Configuration(proxyBeanMethods = false)
class SessionSecurity {
    @Bean
    SecurityFilterChain brokerSecurityFilterChain(HttpSecurity http, BrokerSettings settings) throws Exception {
        String provider = settings.dhan() ? "dhan" : "kite";
        String internal = "/internal/v1/" + provider;
        String owner = "/owner/v1/" + provider;
        return http.csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .requestCache(AbstractHttpConfigurer::disable)
                .exceptionHandling(errors -> errors.authenticationEntryPoint((request, response, failure) ->
                        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED))
                        .accessDeniedHandler((request, response, failure) ->
                                response.setStatus(HttpServletResponse.SC_FORBIDDEN)))
                .addFilterBefore(new BearerFilter(settings), AnonymousAuthenticationFilter.class)
                .authorizeHttpRequests(access -> access
                        .requestMatchers(HttpMethod.GET, "/actuator/health", "/actuator/health/liveness",
                                "/actuator/health/readiness", "/callback/v1/" + provider).permitAll()
                        .requestMatchers(HttpMethod.GET, internal + "/status", internal + "/credentials")
                            .hasRole("CONSUMER")
                        .requestMatchers(HttpMethod.POST, internal + "/socket-owner",
                                internal + "/socket-owner/release", internal + "/recheck").hasRole("CONSUMER")
                        .requestMatchers(HttpMethod.GET, "/actuator/health/session", owner + "/status",
                                owner + "/socket-owners").hasRole("OWNER")
                        .requestMatchers(HttpMethod.POST, owner + "/login", owner + "/revoke",
                                owner + "/recover", owner + "/socket-owner/fence", owner + "/exchange").hasRole("OWNER")
                        .anyRequest().denyAll())
                .build();
    }

    private record Key(String identity, String role, byte[] token) {}

    private static final class BearerFilter extends OncePerRequestFilter {
        private final java.util.List<Key> keys;
        private final boolean mockMode;

        BearerFilter(BrokerSettings settings) {
            keys = Stream.concat(Stream.of(new Key(settings.scope().owner(), "ROLE_OWNER", bytes(settings.ownerToken()))),
                    settings.consumers().entrySet().stream().map(entry ->
                            new Key(entry.getKey(), "ROLE_CONSUMER", bytes(entry.getValue().token())))).toList();
            mockMode = settings.mockMode();
        }

        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain next)
                throws ServletException, IOException {
            response.setHeader("Cache-Control", "no-store");
            response.setHeader("Referrer-Policy", "no-referrer");
            response.setHeader("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'");
            if (!mockMode && !request.isSecure()) {
                response.setStatus(HttpServletResponse.SC_FORBIDDEN);
                return;
            }
            String authorization = request.getHeader("Authorization");
            if (authorization != null) {
                if (!authorization.startsWith("Bearer ") || authorization.length() > 207) {
                    response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                    return;
                }
                byte[] supplied = bytes(authorization.substring(7));
                Key match = null;
                for (Key key : keys) {
                    if (MessageDigest.isEqual(key.token(), supplied)) {
                        match = key;
                    }
                }
                if (match == null) {
                    response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                    return;
                }
                SecurityContextHolder.getContext().setAuthentication(UsernamePasswordAuthenticationToken.authenticated(
                        match.identity(), null, AuthorityUtils.createAuthorityList(match.role())));
            }
            next.doFilter(request, response);
        }

        private static byte[] bytes(String token) {
            return token.getBytes(StandardCharsets.UTF_8);
        }
    }
}
