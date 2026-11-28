# UA Leaderboard

`User-Agent` 헤더를 사용자 이름으로 인식해 HTTP 요청 수, 접속 IP 수, 최근 RPS(초당 요청 수)를 집계하고 실시간 순위표를 제공하는 경량 Go 서버입니다.

## 엔드포인트

- **순위표 UI**: `GET /rank` (또는 `/leaderboard`)
- **통계 JSON API**: `GET /api/stats`
- **헬스체크**: `GET /healthz`
- **요청 집계 대상**: 위 경로와 `/favicon.ico`를 제외한 모든 HTTP 요청 (`/` 포함)
  - 응답은 트래픽 절감을 위해 바디 없는 `204 No Content`로 반환됩니다.
- **초기화**: `POST /api/reset` (`-admin-token` 설정 시 `Authorization: Bearer <token>` 필요)

## 빌드 및 실행

### GCP 일반 x86_64 VM용 크로스 빌드
```bash
GOOS=linux GOARCH=amd64 go build -o ua-leaderboard-amd64 .
```

### GCP ARM64(Tau T2A 등) VM용 빌드
```bash
GOOS=linux GOARCH=arm64 go build -o ua-leaderboard-arm64 .
```

### 실행 예시
```bash
# 8080 포트로 실행
./ua-leaderboard -addr :8080

# 80 포트로 직접 실행 + 초기화 토큰 지정
sudo ./ua-leaderboard -addr :80 -admin-token mysecret
```

### 주요 옵션
- `-addr` (기본 `:8080`): 리슨 주소
- `-data` (기본 `stats.json`): 10초마다 및 종료 시 저장할 스냅샷 파일 경로 (빈 문자열이면 비활성화)
- `-trust-proxy` (기본 `false`): 리버스 프록시/Cloudflare 뒤에서 `CF-Connecting-IP`, `X-Forwarded-For`, `X-Real-IP` 신뢰 여부
- `-admin-token` (기본 `""`): `POST /api/reset`용 관리자 토큰
- `-max-users` (기본 `10000`): 메모리에 보관할 최대 User-Agent 수
- `-max-ips` (기본 `5000`): User-Agent당 추적할 최대 IP 수
