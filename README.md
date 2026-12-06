# Local AWS Lab

AWS 계정에 연결하지 않고 AWS Emulator로 SQS·S3·DynamoDB를 실습한 5편 시리즈입니다. Kafka와 PostgreSQL은 해당 회차에서 별도로 실행한 구성요소입니다. 로컬 관측 결과는 실제 AWS의 권한, 서비스 한도, 처리량 또는 운영 환경의 동작을 보장하지 않습니다.

> **후속 실습** · [DuckDB + S3 에뮬레이터 바로 실행](extras/duckdb-s3/README.md)
> 로컬과 에뮬레이터에서 같은 Parquet를 읽고, 중복된 이벤트가 집계에 미치는 영향을 확인해요.

## 시리즈 읽기 가이드

[한국어 시리즈 전체 보기 · KeyFlow](https://www.keyflow.me/@curogom/series/2026-11-15-aws-emulator)

처음이라면 1편부터 순서대로 읽어보세요. S3 알림 누락과 보정을 실습하려면 4편에서 정상·보정 경로를 먼저 읽고, 5편의 실행기로 직접 확인하면 됩니다.

| 회차 | 발행 글 | 어디에 주목할까요? | 공개 저장소에서 실행 |
|---|---|---|---|
| [1. SQS와 Kafka 장애 복구](part1/README.md) | [한국어 · KeyFlow](https://www.keyflow.me/@curogom/post/2026-11-15-%EB%A1%9C%EC%BB%AC%EC%97%90%EC%84%9C-%EC%8B%A4%ED%96%89%ED%95%98%EB%8A%94-aws-%EC%8B%A4%ED%97%98%EC%8B%A4-1-sqs%EC%99%80-kafka-%EC%9E%A5%EC%95%A0-%EB%B3%B5%EA%B5%AC) · [English · Medium](https://curogom.dev/running-aws-locally-part-1-sqs-and-kafka-crash-recovery-69736e38363c) | DB 저장, SQS ACK, Kafka offset commit의 순서와 재처리 결과 | 루트 실행기 |
| [2. S3 파일 처리와 재시도](part2/README.md) | [한국어 · KeyFlow](https://www.keyflow.me/@curogom/post/2026-11-17-%EB%A1%9C%EC%BB%AC%EC%97%90%EC%84%9C-%EC%8B%A4%ED%96%89%ED%95%98%EB%8A%94-aws-%EC%8B%A4%ED%97%98%EC%8B%A4-2-s3-%ED%8C%8C%EC%9D%BC-%EC%B2%98%EB%A6%AC-%ED%8C%8C%EC%9D%B4%ED%94%84%EB%9D%BC%EC%9D%B8%EA%B3%BC-%EC%9E%AC%EC%8B%9C%EB%8F%84) · [English · Medium](https://curogom.dev/running-aws-locally-part-2-an-s3-file-processing-pipeline-and-retries-7b0fc9570c1a) | 재시도 전후 출력 객체의 유무와 SHA-256 | 루트의 S3 전용 실행기 |
| [3. RAG 문서 중복 처리](part3/README.md) | [한국어 · KeyFlow](https://www.keyflow.me/@curogom/post/2026-11-19-%EB%A1%9C%EC%BB%AC%EC%97%90%EC%84%9C-%EC%8B%A4%ED%96%89%ED%95%98%EB%8A%94-aws-%EC%8B%A4%ED%97%98%EC%8B%A4-3-rag%EC%97%90-%EA%B0%99%EC%9D%80-%EB%AC%B8%EC%84%9C%EB%A5%BC-%EB%91%90-%EB%B2%88-%EB%84%A3%EB%8A%94%EB%8B%A4%EB%A9%B4) · [English · Medium](https://curogom.dev/running-aws-locally-part-3-what-if-a-rag-pipeline-receives-the-same-document-twice-8e7b714c18a3) | 동일 작업과 새 문서 버전의 구분, 작업 소유권과 검색 노출 조건 | 읽기 가이드 · 실행 코드 미포함 |
| [4. S3 알림 누락과 보정](part4/README.md) | [한국어 · KeyFlow](https://www.keyflow.me/@curogom/post/2026-11-24-%EB%A1%9C%EC%BB%AC%EC%97%90%EC%84%9C-%EC%8B%A4%ED%96%89%ED%95%98%EB%8A%94-aws-%EC%8B%A4%ED%97%98%EC%8B%A4-4-s3-%EC%95%8C%EB%A6%BC%EC%9D%B4-%EB%B9%A0%EC%A7%84-%ED%8C%8C%EC%9D%BC%EC%9D%80-%EC%96%B4%EB%96%BB%EA%B2%8C-%EC%B0%BE%EC%9D%84%EA%B9%8C%EC%9A%94) · [English · Medium](https://curogom.dev/running-aws-locally-part-4-how-do-you-find-a-file-when-its-s3-notification-is-missing-fb8affe5dd7c) | 실제 알림으로 처리되는 경로와 원본을 대조하는 보정 경로 | 읽기 가이드 · 5편에서 시나리오 재실행 |
| [5. 초기화 후 재현](part5/README.md) | [한국어 · KeyFlow](https://www.keyflow.me/ko/@curogom/post/2026-11-26-%EB%A1%9C%EC%BB%AC%EC%97%90%EC%84%9C-%EC%8B%A4%ED%96%89%ED%95%98%EB%8A%94-aws-%EC%8B%A4%ED%97%98%EC%8B%A4-5-%EC%97%90%EB%AE%AC%EB%A0%88%EC%9D%B4%ED%84%B0%EB%A5%BC-%EB%B9%84%EC%9A%B0%EA%B3%A0-%EB%8B%A4%EC%8B%9C-%EB%8F%8C%EB%A0%A4%EB%8F%84-%EA%B0%99%EC%9D%80-%EA%B2%B0%EA%B3%BC%EA%B0%80-%EB%82%98%EC%98%AC%EA%B9%8C%EC%9A%94) · [English · Medium](https://curogom.dev/running-aws-locally-part-5-do-you-get-the-same-result-after-a-clean-start-aae142411f13) | 빈 시작 상태, 시나리오별 판정, 두 호스트 간 결과 일치 | 독립 실행 패키지 |

루트 빠른 시작은 1·2편을 위한 것입니다. 5편은 별도 에뮬레이터 버전과 실행 절차를 사용하므로 [5편 README](part5/README.md)를 따라가세요.

### 시리즈 다음에 보면 좋은 실습

[DuckDB + S3 에뮬레이터](extras/duckdb-s3/README.md)는 5편과 같은 에뮬레이터를 저장소로 두고 데이터를 읽는 후속 실습입니다. DuckDB는 로컬에서 실행하며, Docker 없이 집계만 먼저 확인할 수도 있어요.

## 빠른 시작

필수: 실행 중인 Docker 엔진, Python 3.10 이상, Bash, curl. `-O`/`PYTHONOPTIMIZE`는 지원하지 않습니다. ARM64 Mac에서 검증했습니다.
프로젝트는 Docker에 파일 공유된 경로(Colima 기본값에서는 홈 디렉터리)에 clone하세요. 공유되지 않은 `/tmp`에서는 인증서 파일이 호스트에 보이지 않아 readiness가 실패할 수 있습니다.
Docker VM은 2 CPU/4 GiB로 시험했으며, 다른 무거운 작업과 병행하지 않는 것을 권장합니다.
최초 실행에는 공식 이미지/패키지와 Python 의존성을 다운로드할 인터넷이 필요합니다.

```bash
git clone https://github.com/curogom/local-aws-lab.git
cd local-aws-lab
./setup.sh
./run-all.sh
```

`setup.sh`는 로컬 `.venv`와 작업 디렉터리를 만듭니다.
`run-all.sh`는 단위 테스트 → 전용 AWS Emulator 시작 → SQS/한도 관측 → S3 기본·프로세스 종료 검증 → 에뮬레이터 정지 → Kafka 테스트 → Kafka 정지 순서로 실행합니다.
실패한 검증은 0이 아닌 종료 코드를 반환합니다.
SQS·Kafka의 추가 프로세스 종료·동시 소비자·지속 유입 시나리오까지 실행하려면 다음 명령을 사용합니다(POSIX 환경).

```bash
./run-all.sh --advanced
```

전체 실행도 전용 컨테이너만 순차적으로 시작/정지하며, 기존 9297 에뮬레이터에는 손대지 않습니다. JSON/SQLite는 `results/`에 생성됩니다.

### 격리와 안전

- SQS·S3 연결은 코드에서 `https://127.0.0.1:9298`로 고정합니다. 실제 AWS endpoint로 바꾸는 옵션은 없습니다.
- 에뮬레이터가 생성한 `.runtime/emulator/9298/`의 테스트 자격증명과 CA만 사용합니다. 실제 AWS 프로필이나 credential chain을 사용하지 않습니다.
- `queue-reliability-emulator`와 `queue-reliability-kafka`는 이 실습 전용입니다. 기존 `aws-emulator-local`은 중지하지 않습니다. 저장소 이름 변경 후에도 컨테이너 이름과 소유권 label은 기존 세션과의 호환성을 위해 유지합니다.
- 기존 동명 컨테이너는 소유 label을 확인합니다. 기존 에뮬레이터나 실행 중인 Kafka가 있으면 전체 실행은 거부합니다.
- 실행·시작·중지 스크립트는 사용자 공통 파일 잠금(`$XDG_CACHE_HOME/local-aws-lab/9298-19092.lock`, 기본 `~/.cache/`)을 사용합니다. 다른 checkout에서도 같은 캐시 경로를 사용하면 중복 실행은 종료 코드 75로 거부됩니다. 잠금 파일은 지우지 마세요. 프로세스 종료 시 잠금이 해제되므로 파일이 남아 있어도 재실행할 수 있습니다.
- 전체 실행과 S3 실행기는 자신이 시작한 컨테이너를 정리하며, 정리 실패는 성공으로 처리하지 않습니다. 직접 실행한 Python CLI와 Docker 명령은 잠금에 참여하지 않으므로 통합 실행과 병행하지 마세요.
- AWS Emulator는 종료 시 모든 메모리 리소스가 없어집니다. **이 전용 인스턴스에는 보관할 데이터나 다른 작업을 넣지 마세요.**
- 포트는 localhost에만 공개합니다. telemetry OFF. 인증서 검증을 끄지 않습니다.
- Kafka는 단일 브로커, RF1, heap512MiB, 메모리1.5GiB, 3개 테스트 파티션입니다. 컨테이너는 재시작 가능하도록 남습니다.
- SQS 큐는 finally에서, Kafka 토픽은 성공 시 정리합니다. 실패 중단 후 Kafka 토픽이 남을 수 있으며 retention은 메시지만 만료시킵니다.
- 외부 결제/메일/LLM API 호출은 없습니다. 문자열 대문자 변환이 합성 작업입니다.

## 개별 실행

```bash
./scripts/emulator-start.sh
.venv/bin/python lab.py sqs --count 500
.venv/bin/python probe_limit.py
./scripts/emulator-stop.sh

./kafka-start.sh
.venv/bin/python lab.py kafka --count 500
./scripts/kafka-stop.sh
```

두 실습은 자원 절약을 위해 순차 실행합니다. count는 10~900이며 10% 중복 이벤트가 추가됩니다.
Kafka의 로컬 포트는 `19092`입니다. 이미 사용 중이면 다른 서비스를 중단하지 말고 충돌을 먼저 해결하세요.

## 검증 범위

- SQS visibility timeout 만료 후 재전달과 native DLQ (`maxReceiveCount=2`).
- 워커 1/2/4개, 500 unique + 50 duplicate 입력에서 결과 500행과 중복 억제.
- 결과 저장 후 ACK하지 않는 실패 경계, Kafka offset 미커밋 후 consumer 재시작.
- Kafka offset commit 후 lag 0, 별도 그룹과 seek를 이용한 550개 replay.
- SQLite PRIMARY KEY와 결과 INSERT를 하나의 transaction으로 처리해 중복 효과 억제.

## 결과를 해석할 때

- 기본 `lab.py`는 close/no-ack 모사입니다. 고급 시나리오는 실제 자식 프로세스 SIGKILL과 새 프로세스 재시작을 검증합니다.
- 외부 DB/결제/메일 부작용의 exactly-once를 증명하지 않습니다.
- 고급 Kafka 시나리오는 2개 동시 소비자의 join/leave 재할당을 검증합니다. 복제 장애·다중 AZ, IAM·실제 AWS quota·부하 테스트는 하지 않습니다.
- 기본 예제 p95는 handler+ack이며 elapsed에 빈 poll 대기가 포함됩니다. 고급 stream p50/p95/p99는 송신 admission 시점부터 결과 저장+ACK 완료까지 동일 호스트 시계로 측정하며, admission을 기다린 시간은 제외합니다.
- 실제 Kafka와 에뮬레이터 SQS의 속도를 제품 간 벤치마크로 비교하지 마세요.

## 관측된 에뮬레이터 제한

AWS Emulator **1.0.367**에서 큐당 1,000개 메시지 사전 적재 후 추가 전송에 `OverLimit`이 발생했습니다.
이는 **실제 AWS SQS 한도가 아닙니다.** `probe_limit.py`로 별도 확인하며 향후 버전에서 달라질 수 있습니다.
기본 실습은 550개로 제한합니다. 루트 Dockerfile은 AWS 공식 RPM `1.0.385`를 버전 URL과 아키텍처별 SHA-256으로 고정합니다.
시작 스크립트는 예상 버전과 다르면 실행을 거부합니다. 버전을 올릴 때는 Dockerfile의 패키지 버전과 두 체크섬, 시작 스크립트의 기본 기대값을 함께 변경하고 통합 테스트를 다시 실행하세요. 실행 버전과 이미지 ID는 `results/environment.json`에 기록합니다. 저장된 관측 결과는 `examples/results/`, 설명은 `FINDINGS.md`에 있습니다. [5회차 실습](part5/)은 별도로 `1.0.490`을 사용합니다.

## 공식 근거

- [AWS Emulator 범위와 제한](https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html)
- [AWS Emulator Docker 설치](https://docs.aws.amazon.com/emulator/latest/userguide/getting-started-docker.html)
- [SQS Standard](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues.html)
- [Visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)
- [Dead-letter queue](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)
- [Kafka Quickstart](https://kafka.apache.org/quickstart/)

MIT License. 제3자 Docker 이미지·AWS Emulator 패키지에는 해당 프로젝트의 라이선스가 적용됩니다.

## 고급 실험 구성

| 관점 | 모듈 | 실제 검증 |
|---|---|---|
| SQS process crash | `sqs_crash.py` | commit 전/후 SIGKILL, 새 워커 재시작, 결과 1행 |
| Retry/DLQ | `sqs_retry.py` | 일시 실패 2회차 성공, poison 3회 후 native DLQ, 수동 수리·재전송 |
| 지속 유입/backpressure | `sqs_stream.py` | 1,200건 concurrent 생산/소비, admission 64개 상한, 느린 워커 회복 |
| Kafka process crash | `kafka_crash.py` | DB commit 후 offset 미커밋 SIGKILL, 중복 억제·lag 0 |
| Kafka group rebalance | `kafka_rebalance.py` | A 단독→A/B 분할→B 퇴장→A 전체 재할당, 180건 정합성 |
| 측정·CI | `record_environment.py`, workflows | 버전/환경·재현 결과, 단위 검사와 Docker 통합 실행 |

SQS 고급 CLI: `.venv/bin/python sqs_scenarios.py crash|retry|stream|all`.
Kafka 고급 CLI: `.venv/bin/python kafka_scenarios.py --case crash|rebalance|all`.
해당 전용 브로커가 실행 중일 때 개별 CLI를 사용합니다.

Backpressure는 SQS 자체의 기능이 아니라 **애플리케이션의 bounded admission semaphore**입니다.
최대 outstanding은 승인된 송신 수에서 효과 저장 및 ACK 완료 수를 뺀 값이며 AWS ApproximateNumberOfMessages가 아닙니다.
정상 스트림에서 64개 상한과 최종 0을 검증합니다. 이 in-memory admission 제어 자체의 프로세스 장애 복구는 아직 검증하지 않았습니다.
Retry/DLQ에서 실패 메시지를 수리한 후 재전송하는 단계는 앱의 수동 requeue이며, AWS redrive task API 지원을 주장하지 않습니다.

고급 시나리오 결과는 `results/sqs-advanced-*.json`, `results/qlab-process-*/report.json`에 저장됩니다.
CI는 Linux/Python3.12에서 실제 Docker 통합을 실행하고 합성 JSON만 artifact로 보관합니다.
데이터량 1,200건은 단일 에뮬레이터의 순간 적재 한도를 넘겨 스트리밍한 기능 실험일 뿐, 상용 대용량 처리 성능의 증거가 아닙니다.

SQS의 `before_commit` 경계는 INSERT 호출 전(effect 시작 전)입니다. 열린 미커밋 DB 트랜잭션의 rollback을 검증한 것은 아닙니다. 실패 시 Python 예외와 CI console 로그를 확인하세요. JSON report는 성공 경로 중심이며 child 상세 로그는 로컬 results 폴더에만 남습니다.

## 시리즈 2편 — S3 업로드와 파일 처리 재시도

```bash
./scripts/s3-run.sh
```

기존 실습과 같은 전용 9298 인스턴스에서 S3 CRUD, 실제 presigned PUT, 동일 요청 ID 충돌, 처리 단계별 실패 후 재시도를 검증합니다. 상시 9297 인스턴스는 변경하지 않습니다. 전체 `run-all.sh`에도 포함됩니다.

[실행 방법·관측 결과·한계](docs/part2-s3.md)를 먼저 읽어주세요. 기본 10개 시나리오의 실패 주입은 Python 예외이며 네트워크 단절이나 프로세스 강제종료 실험은 아닙니다. S3 출력 객체의 내용 수렴이지 exactly-once 실행 보장이 아니며, 동시 업로드의 원자적 소유권은 다음 편 범위입니다.

추가 검증은 실제 자식 프로세스를 SIGKILL로 종료한 뒤 새 프로세스에서 재시도합니다. 쓰기 전에는 결과가 없고, 쓰기 후에는 결과가 이미 존재하며, 두 경우 모두 동일한 결과 객체로 수렴하는지 확인합니다. 네트워크 단절이나 exactly-once 처리를 보장하는 실험은 아닙니다. 자세한 범위는 [2편 실습 문서](docs/part2-s3.md)를 참고해 주세요.
