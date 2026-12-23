# user_waiting_system

대규모 트래픽이 몰릴 때 서비스를 보호하기 위한 **접속자 대기열 시스템**입니다.
패스트캠퍼스 강의를 보며 구현한 학습 프로젝트이고, 목표는 "동시 접속이 몰리는 상황을 Redis와 비동기 논블로킹 서버로 어떻게 제어하는가"를 직접 만들어 보며 이해하는 것이었습니다.

- 사용자가 몰리면 바로 서비스에 들어가지 못하고 **대기 순번**을 받습니다.
- 서버가 일정 주기로 정해진 인원만 **입장 허용**합니다.
- 허용된 사용자는 토큰 쿠키를 받아 원래 서비스로 이동합니다.

처음 구현한 뒤 직접 실행하며 문제 6가지를 찾아 하나씩 재현하고 고쳤습니다. 개선 전 코드는 태그 `baseline-before-fix`로 남겨 두었고, 아래 [한계와 개선 계획](#한계와-개선-계획)에 무엇을 어떻게 고쳤는지 정리했습니다.

## 기술 스택

| 구분 | 사용 기술 |
|---|---|
| 언어 / 빌드 | Java 17, Gradle (wrapper 9.2.1) |
| 프레임워크 | Spring Boot 4.0.1 |
| 대기열 서버 (`flow`) | Spring WebFlux, Spring Data Redis Reactive, Thymeleaf, Lombok |
| 대상 서비스 (`demo`) | Spring Web MVC, Thymeleaf |
| 저장소 | Redis (Sorted Set) |

## 프로젝트 구성

```
user_waiting_system
├── flow/   # 대기열 서버 (포트 9010) - 대기 등록, 순번 조회, 입장 허용, 대기 화면
├── demo/   # 보호 대상이 되는 가상 서비스 (포트 9000) - 입장 허용 여부를 확인하고 아니면 대기 화면으로 보냄
├── compose.yaml   # Redis, flow, k6 측정용 구성 (flow는 CPU 2코어로 제한)
└── loadtest/      # k6 부하 시나리오
```

`flow` 주요 파일

| 파일 | 역할 |
|---|---|
| `service/UserQueueService.java` | 대기열 등록, 순번 조회, 입장 허용, 토큰 생성, 스케줄러 |
| `controller/UserQueueContoller.java` | 대기열 REST API (`/api/v1/queue`) |
| `controller/WaitingRoomController.java` | 대기 화면 (`/waiting-room`) |
| `exception/*` | 공통 예외 응답 (`UQ-0001` ~ `UQ-0003`) |
| `templates/waiting-room.html` | 3초마다 순번을 갱신하는 대기 화면 |

## 동작 흐름

```mermaid
sequenceDiagram
    participant U as 사용자 브라우저
    participant D as demo (9000)
    participant F as flow (9010)
    participant R as Redis

    U->>D: GET /?user_id=1
    D->>F: GET /api/v1/queue/allowed (쿠키 토큰 전달)
    F-->>D: allowed=false
    D-->>U: 302 flow /waiting-room
    U->>F: GET /waiting-room
    F->>R: Lua 스크립트로 대기 등록 (중복 확인 + 순번 부여)
    F-->>U: 대기 화면 (현재 순번)

    loop 3초마다 폴링
        U->>F: GET /api/v1/queue/rank
        F->>R: ZRANK wait
        F-->>U: 순번
    end

    Note over F,R: 10초마다 스케줄러가 대기열 앞 3명을 꺼냄
    F->>R: Lua 스크립트로 wait에서 꺼내 proceed에 추가 (한 번에)

    U->>F: GET /api/v1/queue/rank (순번 -1)
    U->>F: GET /api/v1/queue/touch
    F-->>U: 입장 허용된 사용자만 Set-Cookie user-queue-default-token (300초)
    U->>F: /waiting-room 재진입
    F-->>U: 302 redirect_url (demo)
    U->>D: GET /?user_id=1 (쿠키 포함)
    D->>F: GET /api/v1/queue/allowed
    F-->>D: allowed=true
    D-->>U: 서비스 화면
```

핵심 아이디어 정리

1. **Redis Sorted Set으로 대기열 구현**: 등록할 때마다 증가하는 번호(`INCR`)를 score로 써서 먼저 온 사람이 앞에 서고, `ZRANK`로 내 순번을 O(log N)에 구합니다.
2. **대기열(`wait`)과 입장 허용 목록(`proceed`)을 분리**: 입장 허용은 `wait`에서 꺼내 `proceed`에 넣는 방식입니다.
3. **큐 이름을 키에 포함**: 큐 이름별로 독립된 대기열을 운영할 수 있습니다 (기본값 `default`).
4. **쿠키 토큰으로 입장 증명**: 입장이 허용된 사용자에게만 비밀키(`queue.token-secret`)로 서명한 HMAC-SHA256 토큰을 쿠키로 내려주고, demo 서버는 이 토큰을 flow 서버에 확인합니다. flow는 토큰이 맞는지와 `proceed` 목록에 있는지를 모두 확인합니다. flow가 내려준 쿠키를 demo가 읽을 수 있는 이유는 쿠키가 포트별로 분리되지 않아 `127.0.0.1`의 9010과 9000이 같은 쿠키를 공유하기 때문입니다.
5. **WebFlux 논블로킹 처리**: 대기열 서버는 `ReactiveRedisTemplate`로 Redis를 호출해 스레드를 막지 않습니다.
6. **여러 Redis 명령은 Lua 스크립트로 묶어서 실행**: 대기 등록(중복 확인, 번호 부여, 추가)과 입장 허용(꺼내기, 옮기기)을 각각 스크립트 하나로 실행해, 동시 요청이나 중간 장애에 상태가 어긋나지 않게 했습니다.

### Redis 키 설계

| 키 | 타입 | member | score | 용도 |
|---|---|---|---|---|
| `users:queue:{queue}:wait` | Sorted Set | userId | 등록 순서 번호 (`seq` 키의 `INCR` 값) | 대기 중인 사용자 |
| `users:queue:{queue}:proceed` | Sorted Set | userId | 허용 시각 (epoch 초) | 입장이 허용된 사용자 |
| `users:queue:{queue}:seq` | String | - | - | 등록 순서 번호를 만드는 카운터 |

## API

공통: `queue` 파라미터는 생략하면 `default`입니다.

| 메서드 | 경로 | 파라미터 | 응답 | 설명 |
|---|---|---|---|---|
| POST | `/api/v1/queue` | `queue`, `user_id` | `{ "rank": 1 }` | 대기열 등록. 이미 등록된 사용자면 `409` + `UQ-0001` |
| POST | `/api/v1/queue/allow` | `queue`, `count` + 헤더 `X-Admin-Key` | `{ "requestCount": 3, "allowedCount": 3 }` | 대기열 앞 `count`명을 입장 허용. 관리 키가 없거나 틀리면 `401` + `UQ-0003` |
| GET | `/api/v1/queue/allowed` | `queue`, `user_id`, `token` | `{ "allowed": true }` | 토큰으로 입장 허용 여부 확인 |
| GET | `/api/v1/queue/rank` | `queue`, `user_id` | `{ "rank": 3 }` | 내 대기 순번. 대기열에 없으면 `-1` |
| GET | `/api/v1/queue/touch` | `queue`, `user_id` | 토큰 문자열 + `Set-Cookie` | 입장이 허용된 사용자에게만 토큰 쿠키 발급 (쿠키 유효 300초). 허용되지 않았으면 `403` + `UQ-0002` |
| GET | `/waiting-room` | `queue`, `user_id`, `redirect_url` | HTML | 대기 화면. 이미 허용된 토큰이면 `redirect_url`로 이동 |

## 실행 방법

사전 준비: JDK 17 이상, Redis (`127.0.0.1:6379`)

```bash
# 1. Redis 실행 (Docker 사용 시)
docker run --name redis -d -p 6379:6379 redis

# 2. 대기열 서버 (포트 9010)
cd flow
./gradlew bootRun

# 3. 대상 서비스 (포트 9000) - 새 터미널에서
cd demo
./gradlew bootRun
```

브라우저에서 아래 주소로 접속합니다. 코드에 주소가 `127.0.0.1`로 고정되어 있어서 `localhost`가 아니라 `127.0.0.1`로 접속해야 합니다.

```
http://127.0.0.1:9000/?user_id=1
```

여러 사용자를 흉내 내려면 `user_id`를 바꿔가며 여러 탭에서 접속합니다. 스케줄러가 10초마다 앞 3명씩 입장시키므로 4명 이상이 접속하면 대기 화면에서 순번이 줄어드는 모습을 볼 수 있습니다.

> Windows는 `./gradlew` 대신 `gradlew.bat`을 사용합니다.

수동으로 입장을 허용하려면 관리 키를 헤더에 넣어 호출합니다. 개발용 기본값은 `dev-admin-key-change-me`입니다.

```bash
curl -X POST "http://127.0.0.1:9010/api/v1/queue/allow?queue=default&count=3" -H "X-Admin-Key: dev-admin-key-change-me"
```

### Docker Compose로 부하 측정

Redis와 flow를 컨테이너로 띄우고 k6로 부하를 줍니다. flow는 CPU 2코어, 메모리 1GB로 제한되며 스케줄러는 꺼져 있습니다. demo는 포함되어 있지 않습니다.

```bash
docker compose up -d --build redis flow
docker compose exec redis redis-cli FLUSHALL
docker compose --profile loadtest run --rm k6
```

첫 빌드는 Gradle 의존성을 받느라 몇 분 걸립니다. 호스트에서 flow를 직접 실행 중이면 9010 포트가 겹치므로 먼저 종료하세요. 측정은 매번 Redis를 비우고 시작합니다.

### 테스트

```bash
cd flow
./gradlew test
```

Testcontainers로 Redis(`redis:7-alpine`) 컨테이너를 띄워서 실행하므로 Docker가 실행 중이어야 합니다.

## 설정

`flow/src/main/resources/application.yaml`

| 항목 | 값 | 설명 |
|---|---|---|
| `server.port` | 9010 | 대기열 서버 포트 |
| `spring.data.redis.host / port` | 127.0.0.1 / 6379 | Redis 접속 정보 |
| `scheduler.enabled` | true | 자동 입장 허용 스케줄러 on/off |
| `queue.token-secret` | 환경변수 `QUEUE_TOKEN_SECRET` (기본값 `dev-only-secret-change-me`) | 입장 토큰 서명용 비밀키 |
| `queue.admin-key` | 환경변수 `QUEUE_ADMIN_KEY` (기본값 `dev-admin-key-change-me`) | `/allow` 호출용 관리 키 |

기본값은 로컬 개발용이라 소스에 그대로 들어 있습니다. 실제로 배포한다면 두 값을 반드시 환경변수로 바꿔야 합니다.

스케줄러 값(초기 지연 5초, 실행 간격 10초, 1회 허용 인원 3명)은 현재 `UserQueueService` 안에 상수로 들어 있습니다.

## 성능 측정

측정 환경: 단일 Windows PC(i5-1340P, 16GB)의 Docker Desktop에서 Redis 8(영속화 끔), flow(CPU 2코어, 메모리 1GB 제한), k6를 같은 컨테이너 네트워크로 실행했습니다. 서버와 측정 도구가 한 PC의 자원을 나눠 쓰므로 운영 환경의 성능을 대표하지 않습니다.

시나리오: 가상 사용자 100, 300, 500, 1000, 2000명을 단계별로 20초씩 실행하고, 반복마다 새 사용자로 대기 등록과 순번 조회를 합니다. 스케줄러는 껐습니다. 아래는 서버 기동 후 이어서 실행한 2회 측정의 범위입니다.

| 가상 사용자 | 처리량 (req/s) | p95 응답 시간 | 실패 |
|---|---|---|---|
| 100 | 약 12,500~12,600 | 36~38 ms | 0 |
| 300 | 약 13,300 | 86~91 ms | 0 |
| 500 | 약 13,200~13,600 | 118~120 ms | 0 |
| 1000 | 약 12,500~12,600 | 169~172 ms | 0 |
| 2000 | 약 11,300~11,400 | 285~292 ms | 0 |

- 부하 중 flow가 CPU 제한(2코어)에 붙어 있었고 Redis와 k6는 여유가 있었습니다. 이 환경에서는 flow의 CPU가 병목이었고, 처리량은 300~500명 구간에서 정점이었습니다.
- 서버를 막 기동한 직후의 첫 측정은 JVM 워밍업 전이라 처리량이 낮아서(100명 단계 약 3,300 req/s) 위 표에서 뺐습니다. 워밍업이 원인이라고 따로 확인하지는 않았습니다.
- 이전에 flow를 호스트에서 직접 실행하고 k6가 `host.docker.internal`로 접속하던 측정에서는 약 3,000~4,100 req/s에서 처리량이 늘지 않았고, 4회 중 3회에서 간헐적으로 연결이 거부됐습니다. 위 컨테이너 구성에서는 3회 측정(약 344만 건)에서 연결 거부를 포함한 실패가 없었습니다. 다만 서버의 컨테이너화, 접속 경로, Redis 설정이 한꺼번에 바뀌어서 원인은 분리하지 못했고, 두 측정의 수치를 직접 비교해 개선이라고 말할 수는 없습니다.
- 등록과 순번 조회만 측정했고, 위 수치는 서버의 한계가 아니라 이 환경에서 관측된 값입니다.

## 한계와 개선 계획

학습용으로 만든 프로젝트라 실제 서비스에 쓰려면 고칠 부분이 남아 있습니다. 먼저 직접 실행해서 찾은 문제 6가지는 이미 고쳤습니다.

### 직접 찾아서 고친 문제

개선 전 코드는 태그 `baseline-before-fix`, 개선 후 코드는 브랜치 `improvements`(`main`에 합침)입니다.

| # | 문제 | 원인 | 조치 | 검증 |
|---|---|---|---|---|
| 1 | 자동 입장 허용(스케줄러)이 동작하지 않음 | `@EnableScheduling` 선언이 없어 `@Scheduled`가 실행되지 않음 | `@EnableScheduling` 추가 | 기동 후 `called scheduling...` 로그와 자동 입장 확인 |
| 2 | 대기열을 건너뛸 수 있음 | `/touch`가 입장 허용 여부를 확인하지 않고 누구에게나 토큰을 줌. 토큰이 `userId`만 알면 계산되는 SHA-256이라 위조 가능 | `/touch`와 토큰 확인에서 `proceed` 포함 여부 검사, 토큰을 비밀키 기반 HMAC-SHA256으로 변경하고 상수 시간으로 비교 | 자동화 테스트 (개선 전 코드에서 실패 확인) |
| 3 | 입장 허용 API(`POST /allow`)에 인증이 없음 | 누구나 호출해 대기자를 입장시킬 수 있었음 | `X-Admin-Key` 헤더 검사 (`401` + `UQ-0003`) | 자동화 테스트 (개선 전 코드에서 실패 확인) |
| 4 | 같은 초에 등록하면 순서가 뒤바뀜 | score가 초 단위라 같은 score는 userId 문자열 순으로 정렬됨 | `INCR` 시퀀스를 score로 사용 (등록은 Lua 스크립트로 처리) | 자동화 테스트, 동시 300명 등록 포함 (개선 전 코드에서 실패 확인) |
| 5 | 입장 허용이 원자적이지 않음 | `ZPOPMIN`과 `ZADD`가 별도 명령이라 사이에 장애가 나면 사용자가 양쪽에서 모두 사라질 수 있음 | Lua 스크립트 하나로 실행 | 코드 검토만 함. 장애 상황은 재현하지 못했고, 테스트는 정상 동작의 결과만 확인함 |
| 6 | 이미 대기 중인 사용자가 다시 등록하면 순번이 맨 뒤로 밀림 | 중복 등록을 거절하면서도 score를 덮어씀 | 등록 Lua 스크립트에서 존재 여부를 먼저 확인하고 이미 있으면 그대로 두고 `409` + `UQ-0001` | 자동화 테스트 (개선 전 코드에서 실패 확인) |

자동화 테스트는 15개이고, 개선 후 코드에서는 모두 통과합니다. 같은 테스트를 개선 전 코드에서 실행하면 15개 중 8개가 실패합니다. 문제 5와 1은 테스트로 잡지 못하는 점을 위 표에 그대로 적었습니다.

### 아직 남아 있는 한계

- 토큰에 만료 시각이 없음: 쿠키는 300초 뒤 사라지지만 서버가 만든 토큰 자체는 유효 기간이 없고, 같은 토큰을 다시 내밀면 `proceed` 목록에 남아 있는 동안 통과합니다.
- `proceed` 목록이 계속 쌓임: 만료 시각 기준으로 정리하는 작업이 필요합니다.
- 관리 키와 토큰 비밀키의 기본값이 소스에 들어 있음: 로컬 개발용이며, 배포하려면 환경변수로 바꿔야 합니다.
- 단일 인스턴스 전제: 서버를 여러 대 띄우면 스케줄러가 인스턴스마다 돌아 허용 속도가 배가 됩니다.

### 구조 개선

- 하드코딩 제거: `127.0.0.1` 주소, 허용 인원 3명, 스케줄 주기를 `application.yaml` + `@ConfigurationProperties`로 이동
- demo의 대기 화면 리다이렉트에 `queue` 파라미터가 빠져 있어 `default` 큐만 동작함
- `proceed` 목록 정리와 토큰 만료 시각 도입 (위 한계 참고)
- 미사용 코드 정리: 시작 시 `testkey` 저장, flow의 `spring.application.name: website`
- 서버를 여러 대 띄울 때 스케줄러가 중복 실행되지 않도록 ShedLock 같은 분산 락 도입

### 추가하면 좋은 기능

- **폴링 대신 SSE / WebSocket**: 3초 폴링을 서버 푸시로 바꾸고 요청 수와 지연을 비교
- **예상 대기 시간 표시**: `순번 ÷ 1회 허용 인원 × 스케줄 주기`
- **이탈 처리**: 탭을 닫은 사용자가 대기열에 남지 않도록 heartbeat와 TTL 도입
- **모니터링**: Spring Actuator + Prometheus + Grafana로 대기 인원, 허용 속도 시각화
- **Docker Compose 확장**: 지금은 Redis와 flow만 있음. demo까지 포함하려면 서버 간 주소(컨테이너용)와 브라우저 주소를 설정으로 분리해야 함
- **관리 API**: 큐별 대기 인원 조회, 허용 속도 조정, 큐 비우기