package com.fastcampus.flow;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;


public abstract class AbstractRedisIntegrationTest {

    protected static final String TEST_ADMIN_KEY = "test-admin-key";

    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    static {
        REDIS.start();
    }

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("scheduler.enabled", () -> "false");   // 스케줄러가 테스트 중 대기자를 입장시키지 않도록
        registry.add("queue.token-secret", () -> "test-token-secret");
        registry.add("queue.admin-key", () -> TEST_ADMIN_KEY);
    }
}