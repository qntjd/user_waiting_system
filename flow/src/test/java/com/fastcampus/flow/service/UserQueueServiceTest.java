package com.fastcampus.flow.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;

import com.fastcampus.flow.AbstractRedisIntegrationTest;
import com.fastcampus.flow.exception.ApplicationException;

import reactor.core.publisher.Flux;

@SpringBootTest
class UserQueueServiceTest extends AbstractRedisIntegrationTest {

    @Autowired
    UserQueueService service;

    String queue;

    @BeforeEach
    void setUp() {
        queue = "test-" + UUID.randomUUID();
    }

    // ---- 문제 4: 같은 초에 등록해도 도착 순서가 유지되어야 한다 ----

    @Test
    @DisplayName("문제 4: 연달아 등록하면 도착한 순서대로 순번을 받는다")
    void register_keepsArrivalOrder() {
        assertEquals(1L, service.registerWaitQueue(queue, 2L).block());
        assertEquals(2L, service.registerWaitQueue(queue, 10L).block());

        assertEquals(1L, service.getRank(queue, 2L).block());
        assertEquals(2L, service.getRank(queue, 10L).block());
    }

    @Test
    @DisplayName("문제 4: 동시에 등록해도 순번이 겹치거나 빠지지 않는다")
    void register_concurrently_assignsUniqueRanks() {
        int n = 300;

        List<Long> ranks = Flux.range(1, n)
                .flatMap(i -> service.registerWaitQueue(queue, i.longValue()), 64)
                .collectList()
                .block();

        assertEquals(n, ranks.size());
        assertEquals(n, new HashSet<>(ranks).size(), "순번이 겹치면 안 된다");
        assertEquals(1L, Collections.min(ranks));
        assertEquals((long) n, Collections.max(ranks));
    }

    // ---- 문제 6: 이미 대기 중인 사용자가 다시 등록해도 순번이 밀리지 않아야 한다 ----

    @Test
    @DisplayName("문제 6: 재등록은 409로 거절되고 기존 순번이 유지된다")
    void register_duplicate_isRejectedAndKeepsRank() throws InterruptedException {
        // 개선 전 코드는 등록 시각(초 단위)을 순번으로 써서, 재등록이 다른 초에 일어날 때만 순번이 밀렸다.
        // 그 상황이 항상 재현되도록 등록 사이에 1초 넘게 쉰다. (개선된 코드에서는 쉬지 않아도 결과가 같다)
        service.registerWaitQueue(queue, 1L).block();
        Thread.sleep(1100);
        service.registerWaitQueue(queue, 2L).block();
        Thread.sleep(1100);

        ApplicationException ex = assertThrows(ApplicationException.class,
                () -> service.registerWaitQueue(queue, 1L).block());

        assertEquals(HttpStatus.CONFLICT, ex.getHttpStatus());
        assertEquals("UQ-0001", ex.getCode());
        assertEquals(1L, service.getRank(queue, 1L).block(), "재등록해도 1번이 2번 뒤로 밀리면 안 된다");
        assertEquals(2L, service.getRank(queue, 2L).block());
    }

    // ---- 문제 5: 입장 허용 (wait -> proceed 이동) ----

    @Test
    @DisplayName("문제 5: 입장 허용은 앞사람부터 요청한 수만큼 proceed로 옮기고 나머지 순번을 유지한다")
    void allowUser_movesInArrivalOrder() {
        for (long id = 1; id <= 5; id++) {
            service.registerWaitQueue(queue, id).block();
        }

        assertEquals(3L, service.allowUser(queue, 3L).block());

        for (long id = 1; id <= 3; id++) {
            assertTrue(service.isAllowed(queue, id).block(), id + "번은 입장 허용되어야 한다");
            assertEquals(-1L, service.getRank(queue, id).block(), id + "번은 대기열에서 빠져야 한다");
        }
        assertFalse(service.isAllowed(queue, 4L).block());
        assertEquals(1L, service.getRank(queue, 4L).block());
        assertEquals(2L, service.getRank(queue, 5L).block());
    }

    @Test
    @DisplayName("문제 5: 대기자가 요청 수보다 적으면 실제로 옮긴 수만 반환한다")
    void allowUser_returnsActuallyMovedCount() {
        service.registerWaitQueue(queue, 1L).block();
        service.registerWaitQueue(queue, 2L).block();

        assertEquals(2L, service.allowUser(queue, 10L).block());
        assertEquals(0L, service.allowUser(queue, 10L).block(), "빈 대기열은 0명");
    }

    // ---- 문제 2: 토큰 검증 ----

    @Test
    @DisplayName("문제 2: 입장 허용된 사용자의 올바른 토큰만 통과한다")
    void token_acceptsOnlyAllowedUsersOwnToken() {
        service.registerWaitQueue(queue, 1L).block();
        service.allowUser(queue, 1L).block();

        String token = service.generateToken(queue, 1L).block();

        assertTrue(service.isAllowedByToken(queue, 1L, token).block());
        assertFalse(service.isAllowedByToken(queue, 1L, "deadbeef").block());
        assertFalse(service.isAllowedByToken(queue, 1L, "").block());
    }

    @Test
    @DisplayName("문제 2: 입장 허용되지 않은 사용자는 올바른 형식의 토큰이 있어도 통과하지 못한다")
    void token_isRejectedForUserNotAllowed() {
        String token = service.generateToken(queue, 99L).block();   // 대기열에 등록도 안 한 사용자

        assertFalse(service.isAllowedByToken(queue, 99L, token).block());
    }

    @Test
    @DisplayName("문제 2: 비밀키 없이 만든 SHA-256 토큰은 통과하지 못한다")
    void token_forgedWithPlainSha256_isRejected() throws Exception {
        service.registerWaitQueue(queue, 1L).block();
        service.allowUser(queue, 1L).block();

        String forged = sha256Hex("user-queue-%s-%d".formatted(queue, 1L));

        assertFalse(service.isAllowedByToken(queue, 1L, forged).block());
    }

    private static String sha256Hex(String input) throws Exception {
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(hash);
    }
}