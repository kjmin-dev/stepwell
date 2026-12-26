# stepwell

[English](README.md)

stepwell은 별도 서비스로 동작하는 Rust 기반 경량 작업 그래프 엔진으로, 장애가 발생해도 작업 상태를 보존합니다. 이름은 건기 동안 물을 저장해 두려고 만든 계단식 우물에서 따왔습니다.

> **상태: 설계 단계.** 이 저장소에는 설계 명세와 빈 워크스페이스만 있으며, 아직 구현하거나 배포한 코드는 없습니다.

느리거나 불안정하거나 속도 제한이 있는 외부 호출을 대량으로 처리하는 작업에 초점을 맞춥니다. 현재 설계는 다음 내용을 다룹니다.

- **작업 그래프 보존:** 프로세스가 비정상 종료되거나 메시지가 중복 전달되어도 작업 간 의존 관계, 재시도, 타임아웃, 취소 상태가 유지됩니다.
- **공유 풀:** 여러 그래프에 걸쳐 동시 실행 수를 제한하고, 우선순위 클래스와 소유자 간 공평한 배분을 적용합니다.
- **부분 재실행:** 그래프를 수정해 입력이 바뀌면 영향받는 작업만 다시 실행합니다.
- **순서가 보장되는 이벤트:** 그래프마다 일련번호가 붙은 이벤트 스트림을 내보내므로, 애플리케이션에서 과금용 사용량 같은 결과를 정확히 한 번만 기록할 수 있습니다.

stepwell은 범용 워크플로 플랫폼이 아닙니다. 임의의 코드를 리플레이하거나 자체 워크플로 언어를 정의하지 않으며, 다른 도구와 비교한 내용은 [설계 문서](docs/design.md#alternatives-considered)에서 설명합니다.

## 전체 구조

```
애플리케이션 ── 작업 그래프 ──▶ stepwell ── 실행 요청 ──▶ 실행기
             ◀── 이벤트 ─────          ◀── 실행 결과 ──
```

애플리케이션은 작업 그래프를 제출하고 이벤트를 받습니다. stepwell은 작업 순서를 정해 실행기에 실행 요청을 보내고, 실행기는 작업을 처리한 뒤 결과를 보고합니다. 세 구성 요소는 각각 독립적으로 배포하고 확장합니다.

엔진은 두 가지 호스트 환경을 지원할 계획입니다.

- **Cloudflare:** Durable Objects와 Queues를 사용하는 전용 Worker로 동작하며, 별도로 관리할 서버가 없습니다.
- **단독 서버:** VM이나 컨테이너에서 단일 실행 파일로 동작합니다. 로컬 SQLite 파일을 써서 단일 인스턴스로 운영하거나, PostgreSQL(18 또는 19)이나 MySQL(9.7 또는 26.10)을 공유해 필요한 수만큼 인스턴스를 실행할 수 있습니다.

## 문서

상세 명세 문서는 영문으로 작성되어 있습니다.

- [설계](docs/design.md): 전체 구성, 보장 범위, 설계 이유. 이 문서부터 읽으면 됩니다.
- [핵심 로직](docs/core.md): 모든 상태 전이, 내부 메시지, 해시와 토큰
- [통신 규격](docs/protocol.md): 애플리케이션과 실행기용 HTTP·큐 API 및 호환성 규칙
- [저장소](docs/storage.md): 컬럼 인코딩, 버전 관리와 마이그레이션, [SQLite](docs/storage-sqlite.md) 및 [PostgreSQL과 MySQL](docs/storage-shared.md) 스키마
- 호스트: [Cloudflare](docs/cloudflare.md), [단독 서버](docs/server.md)
- [SDK](docs/sdk.md): 애플리케이션과 실행기용 Rust 크레이트
- [운영](docs/operations.md): 인증 정보, 모니터링, 규모 산정, 업그레이드, 백업
- [시험](docs/testing.md): 장애 시뮬레이션, 데이터베이스·종단 간 시험, 성능 목표
- [로드맵](ROADMAP.md): 1.0까지의 마일스톤과 완료 기준
- [저장소 규칙](AGENTS.md): 크레이트 경계, 엔지니어링 불변 조건, 검증 명령어

## 구성

| 크레이트 | 역할 |
|---|---|
| [`stepwell`](crates/stepwell) | 애플리케이션과 실행기용 SDK |
| [`stepwell-core`](crates/stepwell-core) | 그래프와 풀의 순수 상태 기계 |
| [`stepwell-protocol`](crates/stepwell-protocol) | 공개 통신 규격 메시지 타입 |
| [`stepwell-sqlite`](crates/stepwell-sqlite) | SQLite 스키마, 쿼리, 마이그레이션 |
| [`stepwell-postgres`](crates/stepwell-postgres) | PostgreSQL 스키마, 쿼리, 마이그레이션 |
| [`stepwell-mysql`](crates/stepwell-mysql) | MySQL 스키마, 쿼리, 마이그레이션 |
| [`stepwell-cloudflare`](crates/stepwell-cloudflare) | Cloudflare Worker 호스트 |
| [`stepwell-server`](crates/stepwell-server) | 단독 서버 호스트 |
| [`stepwell-sim`](crates/stepwell-sim) | 장애 주입 시뮬레이터 |

## 개발

Rust 버전은 `rust-toolchain.toml`에 1.101.0으로 고정되어 있으며, 나머지 도구는 [mise](https://mise.jdx.dev)로 관리합니다.

```sh
mise trust
mise install
mise run check
```

## 라이선스

[MIT](LICENSE)
