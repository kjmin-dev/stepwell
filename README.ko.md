# stepwell

[English](README.md)

stepwell은 별도 서비스로 동작하는 Rust 기반 경량 작업 그래프 엔진으로, 장애가 발생해도 작업 상태를 보존합니다. 이름은 건기 동안 물을 저장해 두려고 만든 계단식 우물에서 따왔습니다.

> **상태: 초기 배포 버전 0.2.0.** 아래 기능은 모두 동작하고 시험을 거쳤지만, 아직 실제 운영에 쓰인 적은 없습니다. 1.0 전까지는 부 버전이 바뀔 때 통신 규격, SDK, 저장 형식이 달라질 수 있습니다. 남은 일은 [로드맵](ROADMAP.md)에 있습니다.

느리거나 불안정하거나 속도 제한이 있는 외부 호출을 대량으로 처리하는 작업에 맞춰 만들었습니다.

- **작업 그래프 보존:** 프로세스가 비정상 종료되거나 메시지가 중복 전달되어도 작업 간 의존 관계, 지연 시작, 재시도, 타임아웃, 취소 상태가 유지됩니다.
- **공유 풀:** 여러 그래프에 걸쳐 동시 실행 수와 기간당 시작 횟수를 제한하고, 우선순위 클래스와 소유자 간 공평한 배분, 소유자별 상한(선택)을 적용합니다.
- **부분 재실행:** 그래프를 수정해 입력이 바뀌면 영향받는 작업만 다시 실행합니다.
- **순서가 보장되는 이벤트:** 그래프마다 일련번호가 붙은 이벤트 스트림을 내보내므로, 애플리케이션에서 과금용 사용량 같은 결과를 정확히 한 번만 기록할 수 있습니다.

stepwell은 범용 워크플로 플랫폼이 아닙니다. 임의의 코드를 리플레이하거나 자체 워크플로 언어를 정의하지 않으며, 다른 도구와 비교한 내용은 [설계 문서](docs/design.md#alternatives-considered)에서 설명합니다.

## 실행해 보기

처음 써 볼 때는 데이터베이스가 필요 없습니다. 빌드하려면 [rustup](https://rustup.rs)과 C·C++ 컴파일러, CMake가 있어야 합니다.

```sh
git clone https://github.com/kjmin-dev/stepwell
cd stepwell
cargo install --locked --path crates/stepwell-server
stepwell-server init    # 설정은 stepwell.toml에, 토큰은 stepwell.env에 씁니다
stepwell-server serve
```

미리 빌드한 실행 파일과 Cloudflare용 Worker는 [릴리스](https://github.com/kjmin-dev/stepwell/releases)에 있고, 컨테이너 이미지 사용법은 [서버 문서](docs/server.md#containers)에 있습니다.

다른 터미널을 열고 같은 디렉터리에서 [예제](examples/books/src/main.rs)를 실행합니다. 책의 여러 쪽을 동시에 그리고 묶은 다음, 한 쪽을 고쳐서 영향받는 작업만 다시 실행하는 예제입니다.

```sh
. ./stepwell.env
cargo run -p books
```

애플리케이션은 `stepwell` 크레이트 하나만 의존하면 됩니다. `cargo add stepwell`로 추가합니다.

```rust
use stepwell::{Attempt, Client, Executor, Graph, Pool, Success, Task};

// 풀은 작업의 동시 실행 수를 제한합니다. 처음에 한 번만 설정하면 됩니다.
let admin = Client::new(address, admin_token)?;
admin.configure_pool("render", &Pool::new("workers", 4)).await?;
admin.configure_pool("cpu", &Pool::new("workers", 1)).await?;

// 작업을 제출합니다.
let client = Client::new(address, client_token)?;
let graph = Graph::new("user-42")
    .task(Task::new("page-1", "render", "render").payload(&page_1)?)
    .task(Task::new("page-2", "render", "render").payload(&page_2)?)
    .task(Task::new("book", "bind", "cpu").after("page-1").after("page-2"));
client.submit("book-9", &graph).await?;

// 작업을 처리합니다. 같은 프로그램이어도 되고 다른 프로그램이어도 됩니다.
Executor::new(Client::new(address, executor_token)?, "workers")
    .concurrency(8)
    .handle_fn("render", async |attempt: Attempt| {
        let page: Page = attempt.payload()?;
        let file = attempt.until_canceled(render(page)).await??;
        Success::json(&file)
    })
    .handle_fn("bind", bind)
    .run()
    .await?;
```

하트비트, 취소, 재시도, 결과 보고는 SDK가 맡습니다. 시험용 메모리 엔진을 비롯한 자세한 내용은 [SDK 문서](docs/sdk.md)에 있습니다. 다른 언어에서는 [HTTP 규격](docs/protocol.md)을 직접 사용합니다.

## 전체 구조

```
애플리케이션 ── 작업 그래프 ──▶ stepwell ── 실행 요청 ──▶ 실행기
             ◀── 이벤트 ─────          ◀── 실행 결과 ──
```

애플리케이션은 작업 그래프를 제출하고 이벤트를 받습니다. stepwell은 작업 순서를 정해 실행기에 실행 요청을 보내고, 실행기는 작업을 처리한 뒤 결과를 보고합니다. 세 구성 요소는 각각 독립적으로 배포하고 확장합니다.

엔진은 두 가지 환경에서 동작합니다.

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
- [로드맵](ROADMAP.md): 구현된 내용과 1.0까지 남은 일
- [저장소 규칙](AGENTS.md): 크레이트 경계, 엔지니어링 불변 조건, 검증 명령어

## 구성

| 크레이트 | 역할 |
|---|---|
| [`stepwell`](crates/stepwell) | 애플리케이션과 실행기용 SDK |
| [`stepwell-core`](crates/stepwell-core) | 그래프와 풀의 순수 상태 기계 |
| [`stepwell-protocol`](crates/stepwell-protocol) | 공개 통신 규격 메시지 타입 |
| [`stepwell-host`](crates/stepwell-host) | 두 호스트가 똑같이 처리하는 부분 |
| [`stepwell-sqlite`](crates/stepwell-sqlite) | SQLite 스키마, 쿼리, 마이그레이션 |
| [`stepwell-shared`](crates/stepwell-shared) | PostgreSQL과 MySQL 스키마, 쿼리, 마이그레이션 |
| [`stepwell-cloudflare`](crates/stepwell-cloudflare) | Cloudflare Worker 호스트 |
| [`stepwell-server`](crates/stepwell-server) | 단독 서버 호스트 |
| [`stepwell-sim`](crates/stepwell-sim) | 장애 주입 시뮬레이터 |
| [`stepwell-bench`](crates/stepwell-bench) | 실행 중인 엔진의 성능 측정 |

`examples/`에는 [서버용](examples/books)과 [Cloudflare용](examples/books-worker) 예제 애플리케이션이 있습니다.

## 개발

Rust 버전은 `rust-toolchain.toml`에 1.101.0으로 고정되어 있으며, 나머지 도구는 [mise](https://mise.jdx.dev)로 관리합니다.

```sh
mise trust
mise install
mise run check
```

나머지 검증 방법은 [CONTRIBUTING.md](CONTRIBUTING.md)에, 취약점 신고 방법은 [SECURITY.md](SECURITY.md)에 있습니다.

## 라이선스

[MIT](LICENSE)
