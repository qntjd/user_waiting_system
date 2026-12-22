package com.fastcampus.flow.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import com.fastcampus.flow.AbstractRedisIntegrationTest;
import com.fastcampus.flow.dto.AllowUserResponse;
import com.fastcampus.flow.dto.AllowedUserResponse;
import com.fastcampus.flow.exception.ApplicationAdvice.ServerExceptionResponse;
import com.fastcampus.flow.service.UserQueueService;

@SpringBootTest
class UserQueueControllerTest extends AbstractRedisIntegrationTest {

    @Autowired
    ApplicationContext context;

    @Autowired
    UserQueueService service;

    WebTestClient client;
    String queue;

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToApplicationContext(context).build();
        queue = "test-" + UUID.randomUUID();
    }

    private WebTestClient.ResponseSpec register(long userId) {
        return client.post()
                .uri("/api/v1/queue?queue={queue}&user_id={userId}", queue, userId)
                .exchange();
    }

    // ---- 문제 6 ----

    @Test
    @DisplayName("문제 6: 이미 등록한 사용자가 다시 등록하면 409(UQ-0001)")
    void register_duplicate_returns409() {
        register(1L).expectStatus().isOk();

        register(1L)
                .expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectBody(ServerExceptionResponse.class)
                .value(body -> assertEquals("UQ-0001", body.code()));
    }

    // ---- 문제 3: 입장 허용 API는 관리 키가 있어야 한다 ----

    @Test
    @DisplayName("문제 3: 관리 키 없이 입장 허용을 호출하면 401(UQ-0003)이고 아무도 입장하지 않는다")
    void allow_withoutAdminKey_isRejected() {
        register(1L).expectStatus().isOk();

        client.post()
                .uri("/api/v1/queue/allow?queue={queue}&count={count}", queue, 1)
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody(ServerExceptionResponse.class)
                .value(body -> assertEquals("UQ-0003", body.code()));

        assertFalse(service.isAllowed(queue, 1L).block(), "거절된 호출로 사용자가 입장하면 안 된다");
    }

    @Test
    @DisplayName("문제 3: 틀린 관리 키로 호출해도 401이고 아무도 입장하지 않는다")
    void allow_withWrongAdminKey_isRejected() {
        register(1L).expectStatus().isOk();

        client.post()
                .uri("/api/v1/queue/allow?queue={queue}&count={count}", queue, 1)
                .header("X-Admin-Key", "wrong-key")
                .exchange()
                .expectStatus().isUnauthorized();

        assertFalse(service.isAllowed(queue, 1L).block());
    }

    @Test
    @DisplayName("문제 3: 올바른 관리 키로 호출하면 요청한 수만큼 입장시킨다")
    void allow_withAdminKey_admitsRequestedCount() {
        register(1L).expectStatus().isOk();
        register(2L).expectStatus().isOk();
        register(3L).expectStatus().isOk();

        client.post()
                .uri("/api/v1/queue/allow?queue={queue}&count={count}", queue, 2)
                .header("X-Admin-Key", TEST_ADMIN_KEY)
                .exchange()
                .expectStatus().isOk()
                .expectBody(AllowUserResponse.class)
                .value(body -> {
                    assertEquals(2L, body.requestCount());
                    assertEquals(2L, body.allowedCount());
                });

        assertTrue(service.isAllowed(queue, 1L).block());
        assertTrue(service.isAllowed(queue, 2L).block());
        assertFalse(service.isAllowed(queue, 3L).block());
    }

    // ---- 문제 2: 대기열을 거치지 않으면 토큰을 받을 수 없다 ----

    @Test
    @DisplayName("문제 2: 입장 허용되지 않은 사용자가 토큰을 요청하면 403(UQ-0002)이고 쿠키도 받지 못한다")
    void touch_forUserNotAllowed_returns403WithoutCookie() {
        client.get()
                .uri("/api/v1/queue/touch?queue={queue}&user_id={userId}", queue, 999L)
                .exchange()
                .expectStatus().isForbidden()
                .expectHeader().doesNotExist(HttpHeaders.SET_COOKIE)
                .expectBody(ServerExceptionResponse.class)
                .value(body -> assertEquals("UQ-0002", body.code()));
    }

    @Test
    @DisplayName("문제 2: 입장 허용된 사용자는 토큰과 쿠키를 받고, 그 토큰만 /allowed를 통과한다")
    void touch_forAllowedUser_issuesTokenAcceptedByAllowedEndpoint() {
        register(7L).expectStatus().isOk();
        service.allowUser(queue, 1L).block();

        String cookieName = "user-queue-%s-token".formatted(queue);

        EntityExchangeResult<String> touched = client.get()
                .uri("/api/v1/queue/touch?queue={queue}&user_id={userId}", queue, 7L)
                .exchange()
                .expectStatus().isOk()
                .expectCookie().exists(cookieName)
                .expectBody(String.class)
                .returnResult();

        // 실제 클라이언트(브라우저, demo 서버)가 쓰는 것은 응답 본문이 아니라 쿠키의 토큰이다.
        String token = touched.getResponseCookies().getFirst(cookieName).getValue();
        assertEquals(service.generateToken(queue, 7L).block(), token, "쿠키의 토큰은 서버가 만든 토큰과 같아야 한다");

        client.get()
                .uri("/api/v1/queue/allowed?queue={queue}&user_id={userId}&token={token}", queue, 7L, token)
                .exchange()
                .expectStatus().isOk()
                .expectBody(AllowedUserResponse.class)
                .value(body -> assertTrue(body.allowed()));

        client.get()
                .uri("/api/v1/queue/allowed?queue={queue}&user_id={userId}&token={token}", queue, 7L, token + "x")
                .exchange()
                .expectStatus().isOk()
                .expectBody(AllowedUserResponse.class)
                .value(body -> assertFalse(body.allowed()));
    }
}