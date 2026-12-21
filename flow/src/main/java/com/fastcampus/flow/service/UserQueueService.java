package com.fastcampus.flow.service;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import com.fastcampus.flow.exception.ErrorCode;


import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import reactor.core.publisher.Mono;
import reactor.util.function.Tuples;

@Slf4j
@Service
@RequiredArgsConstructor
public class UserQueueService {
    private final ReactiveRedisTemplate<String, String> reactiveRedisTemplate;
    private final String USER_QUEUE_WAIT_KEY = "users:queue:%s:wait";
    private final String USER_QUEUE_WAIT_KEY_FOR_SCAN = "users:queue:*:wait";
    private final String USER_QUEUE_PROCEED_KEY = "users:queue:%s:proceed";
    private final String USER_QUEUE_SEQ_KEY = "users:queue:%s:seq";

    @Value("${scheduler.enabled}")
    private boolean scheduling = false;

    @Value("${queue.token-secret}")
    private String toeknSecret;


    private static final RedisScript<Long> REGISTER_SCRIPT = new DefaultRedisScript<>(
        """
            if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
                return -1
            end
            local seq = redis.call('INCR',KEYS[2])
            redis.call('ZADD',KEYS[1],seq, ARGV[1])
            return redis.call('ZRANK', KEYS[1], ARGV[1]) + 1
        """, Long.class);
    
    private static final RedisScript<Long> ALLOW_SCRIPT = new DefaultRedisScript<>(
        """
            local popped = redis.call('ZPOPMIN', KEYS[1], ARGV[2])
            local moved = 0
            for i =1, #popped, 2 do
                redis.call('ZADD', KEYS[2], ARGV[1], popped[i])
                moved = moved + 1
            end
            return moved
        """,Long.class);
    
    

    //대기열 등록 API
    public Mono<Long> registerWaitQueue(final String queue, final Long userId) {
        return reactiveRedisTemplate.execute(
                    REGISTER_SCRIPT,
                    List.of(USER_QUEUE_WAIT_KEY.formatted(queue),USER_QUEUE_SEQ_KEY.formatted(queue)),
                    List.of(userId.toString()))
                .next()
                .filter(rank -> rank > 0)
                .switchIfEmpty(Mono.error(ErrorCode.QUEUE_ALREADY_REGISTERED_USER.build()));
        
    }


    public Mono<Long> allowUser(final String queue, final Long count) {
        return reactiveRedisTemplate.execute(
                ALLOW_SCRIPT,
                List.of(USER_QUEUE_WAIT_KEY.formatted(queue),USER_QUEUE_PROCEED_KEY.formatted(queue)),
                List.of(String.valueOf(Instant.now().getEpochSecond()), String.valueOf(count)))
                .next()
                .defaultIfEmpty(0L);   
        
    }

    public Mono<Boolean> isAllowed(final String queue, final Long userId) {
        return reactiveRedisTemplate.opsForZSet().rank(USER_QUEUE_PROCEED_KEY.formatted(queue), userId.toString())
                .defaultIfEmpty(-1L)
                .map(rank -> rank >= 0);
    }
    
    public Mono<Boolean> isAllowedByToken(final String queue, final Long userId, final String token) {
        return this.isAllowed(queue, userId)
                .filter(allowed -> allowed)
                .flatMap(allowed -> this.generateToken(queue,userId))
                .filter(gen ->MessageDigest.isEqual(
                    gen.getBytes(StandardCharsets.UTF_8), token.getBytes(StandardCharsets.UTF_8)))
                .map(i -> true)
                .defaultIfEmpty(false);
    }

    public Mono<Long> getRank(final String queue, final Long userId) {
        return reactiveRedisTemplate.opsForZSet().rank(USER_QUEUE_WAIT_KEY.formatted(queue), userId.toString())
                .defaultIfEmpty(-1L)
                .map(rank -> rank >= 0 ? rank +1 : rank);
    }

    public Mono<String> generateToken(final String queue, final Long userId) {
        
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(toeknSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            var input = "user-queue-%s-%d".formatted(queue, userId);
            byte[] hash = mac.doFinal(input.getBytes(StandardCharsets.UTF_8));
            return Mono.just(HexFormat.of().formatHex(hash));
        } catch (GeneralSecurityException e){
            return Mono.error(e);
        }
            
        
    }

    @Scheduled(initialDelay = 5000, fixedDelay = 10000)
    public void scheduleAllowUser() {
        if (!scheduling) {
            log.info("passed scheduling...");
            return;
        }
        log.info("called scheduling...");

        var maxAllowUserCount = 3L;
        reactiveRedisTemplate.scan(ScanOptions.scanOptions()
                        .match(USER_QUEUE_WAIT_KEY_FOR_SCAN)
                        .count(100)
                        .build())
                .map(key -> key.split(":")[2])
                .flatMap(queue -> allowUser(queue, maxAllowUserCount).map(allowed -> Tuples.of(queue, allowed)))
                .doOnNext(tuple -> log.info("Tried %d and allowed %d members of %s queue".formatted(maxAllowUserCount, tuple.getT2(), tuple.getT1())))
                .subscribe();
    }


}
