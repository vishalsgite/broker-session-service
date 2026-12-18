package com.marketdata.auth;

import com.marketdata.auth.controller.KiteAuthController;
import com.marketdata.auth.model.AuthSession;
import com.marketdata.auth.model.AuthStatus;
import com.marketdata.auth.provider.KiteAuthProvider;
import com.marketdata.auth.repository.AccessTokenRepository;
import com.marketdata.auth.service.KiteAuthServiceImpl;
import com.marketdata.auth.service.TokenEncryptionService;
import com.marketdata.auth.validator.AuthCallbackValidator;
import com.marketdata.config.security.ServiceApiTokenFilter;
import com.marketdata.config.security.WebSecurityConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(KiteAuthController.class)
@Import({WebSecurityConfig.class, ServiceApiTokenFilter.class})
class LegacyKiteBoundaryReproductionTest {
    @org.springframework.boot.test.mock.mockito.MockBean
    com.marketdata.auth.service.KiteAuthService routeService;

    @Autowired MockMvc mvc;

    @Test
    void unauthenticatedRevokeReachesOwnerLogic() throws Exception {
        mvc.perform(post("/api/v1/auth/kite/revoke")).andExpect(status().isNoContent());
        verify(routeService).revokeSession();
    }

    @Test
    void statusCallsProfileAndInvalidatesOnTemporaryFailureAndRevokeIsLocal() {
        Instant now = Instant.parse("2026-12-18T08:00:00Z");
        var repo = mock(AccessTokenRepository.class);
        var provider = mock(KiteAuthProvider.class);
        var crypto = mock(TokenEncryptionService.class);
        var id = UUID.randomUUID();
        when(repo.findActiveSession("ZERODHA_KITE")).thenReturn(Optional.of(new AuthSession(id,
                "ZERODHA_KITE", "fixture-app", "fixture-ciphertext", null, "fixture-account", null,
                now, now.plusSeconds(500), AuthStatus.ACTIVE, true)));
        when(crypto.decrypt("fixture-ciphertext")).thenReturn("fixture-token");
        when(provider.getProfile("fixture-token")).thenThrow(new IllegalStateException("simulated timeout"));
        var service = new KiteAuthServiceImpl(provider, repo, crypto, new AuthCallbackValidator(), null,
                Clock.fixed(now, ZoneOffset.UTC), event -> { });

        assertEquals(AuthStatus.INVALID, new KiteAuthController(service).getStatus().getBody().status());
        verify(repo).findActiveSession("ZERODHA_KITE");
        verify(repo).updateStatus(id, AuthStatus.INVALID);
        verify(provider).getProfile("fixture-token");
        service.revokeSession();
        verify(repo).deactivateAll("ZERODHA_KITE");
        verifyNoMoreInteractions(provider);
    }
}
