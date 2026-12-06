# DuckDB + S3 에뮬레이터 실습

[저장소 홈](../../README.md) · [AWS 에뮬레이터 시리즈 목차](../../README.md#시리즈-읽기-가이드) · [5편 에뮬레이터 빌드](../../part5/README.md#실행)

DuckDB로 **같은 합성 이벤트를 로컬 파일과 S3 API 너머에서 읽어도 집계가 일치하는지** 확인합니다. S3에서는 단일 Parquet 파일의 부분 읽기와 날짜별 60개 객체 조회를 각각 검증합니다. 시리즈 1~5편 전체를 먼저 실행할 필요는 없어요.

| 먼저 하고 싶은 것 | 아래에서 볼 곳 | 필요한 것 |
|---|---|---|
| 중복 포함 149줄과 고유 이벤트 99건의 차이 | [1. 로컬에서 먼저 실행](#1-로컬에서-먼저-실행) | Python |
| S3에 올려도 집계가 같고 부분 읽기가 되는지 확인 | [2. S3 에뮬레이터에서 이어서 실행](#2-s3-에뮬레이터에서-이어서-실행) | Python, 로컬 Docker, 5편의 이미지 |
| 시연에서 어떤 결과를 보여줄지 확인 | [3. 출력 읽는 법](#3-출력-읽는-법) | 실행 없이 읽어도 됩니다 |

## 1. 로컬에서 먼저 실행

DuckDB 2.0.1은 [Python 3.11 이상](https://pypi.org/project/duckdb/2.0.1/)이 필요해요. Apple Silicon Mac에서 미리 빌드된 패키지로 설치하려면 Python 3.12 이상을 권장합니다. 아래 명령은 저장소 루트에서 실행합니다. 의존성을 처음 설치할 때만 인터넷이 필요하며, 이 단계에는 Docker나 AWS 계정이 필요 없어요.

```bash
git clone https://github.com/curogom/local-aws-lab.git
cd local-aws-lab
python3 --version
python3 -m venv .venv-duckdb
source .venv-duckdb/bin/activate
python -m pip install -r extras/duckdb-s3/requirements.txt
python -B extras/duckdb-s3/demo.py
```

## 2. S3 에뮬레이터에서 이어서 실행

Apple Silicon Mac에서 AWS Emulator **1.0.490**으로 확인했습니다. [5편 빌드 안내](../../part5/README.md#실행)를 따라 같은 Docker 환경에서 이미지를 빌드한 뒤, 저장소 루트에서 아래처럼 실행하세요. Docker Desktop의 기본 소켓을 씁니다.

```bash
python -B extras/duckdb-s3/demo.py \
  --s3-image local-aws-lab-part5-emulator:1.0.490
```

5편의 별도 Colima 프로필을 사용했다면 위 실행 명령에 `--docker-socket "$HOME/.colima/part5-repro/docker.sock"`을 추가하세요. 이미지 빌드와 DuckDB의 `httpfs` 확장 최초 설치에는 인터넷이 필요합니다. 이미 공식 서명을 검증할 수 있는 동일 버전·아키텍처의 확장이 있다면 `--httpfs-extension /path/to/httpfs.duckdb_extension`으로 지정할 수 있어요. 실행기는 서명 없는 확장을 허용하지 않습니다.

실습은 새 컨테이너를 띄우면서 임의의 로컬 포트를 사용합니다. AWS API 주소를 받지 않고, 에뮬레이터가 만든 임시 자격증명과 CA만 사용합니다. 실행이 끝나면 자신이 만든 컨테이너와 합성 파일을 정리합니다. 실제 AWS 계정이나 Athena에는 접속하지 않아요.

## 3. 출력 읽는 법

| 플랫폼 | 합성 실패 기록 | 고유 실패 이벤트 |
|---|---:|---:|
| Android | 50줄 | 33건 |
| iOS | 49줄 | 33건 |
| Web | 50줄 | 33건 |
| 합계 | **149줄** | **99건** |

- **149줄은 실제 장애가 아닙니다.** 이벤트 ID 101의 배수를 실패로 표시하고, 그중 202의 배수는 같은 ID로 한 번 더 넣었습니다. 실습에서 조회한 날짜에는 99건에 중복 50줄이 추가됐어요.
- 로컬의 단일 파일과 날짜별 Parquet 출력이 표와 맞으면 `local: PASS`가 나옵니다.
- S3 모드에서는 객체 크기를 `HeadObject`로 대조하고, 범위 요청으로 Parquet 헤더를 읽습니다. 그다음 DuckDB 자체의 HTTP 로그에서 `PartialContent_206`을 확인합니다. 날짜별 객체 60개에서도 표와 동일해야 통과합니다.
- 앞선 Mac mini 검증에서 단일 파일은 약 13MB였고 필터 쿼리의 부분 읽기 응답은 126.3 KiB였어요. 바이트와 요청 수는 환경·데이터 배치에 따라 달라질 수 있으며, 실제 AWS 성능이나 Athena 요금의 측정값이 아닙니다.

구현은 [demo.py](demo.py)에 있습니다. 생성된 Parquet, 자격증명, 인증서, 원본 HTTP 로그는 저장소에 포함하지 않았어요.
