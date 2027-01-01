# pycubrid 기여 안내

> [CONTRIBUTING.md](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md)의 한국어 번역입니다. 영어 원문이 표준입니다.

`pycubrid`에 기여하려는 관심에 감사드립니다.

GitHub 이슈, PR과 댓글은 영어로 작성하세요. 현지화 문서 기여는 환영하며,
특정 번역 도구를 사용할 필요는 없습니다.

## 5분 만에 CUBRID 써 보기

드라이버를 고치기 전에 실제 CUBRID 서버에서 한번 돌려 보세요. 먼저 [설치](#설치)를 마치세요.
`make`와 Compose v2가 포함된 Docker도 필요합니다. 처음에는 데이터베이스 이미지를 내려받으므로
느린 네트워크에서는 더 걸립니다.

**1. 시작하기.** 이 컴퓨터에 CUBRID를 띄우고, 응답할 때까지 기다린 뒤 예제 행 다섯 개를
보여 줍니다. 33000번 포트가 비어 있어야 합니다. 비어 있지 않으면 여기 나오는 `make` 명령마다
`CUBRID_TEST_PORT=33522`처럼 빈 포트를 붙이세요.

```bash
make try
```

**2. 쿼리하기.** 먼저 CUBRID의 기본 SQL 셸로, 다음에는 pycubrid로 조회합니다:

```bash
make csql SQL="SELECT name FROM example_batch_users WHERE age > 30"
python examples/01_connect.py
```

`SQL` 없이 `make csql`을 실행하면 셸이 열려 어떤 SQL이든 입력할 수 있고, `;exit`로 나옵니다.
연습용 데이터베이스이니 테이블을 만들며 마음껏 써 보세요. 다른 포트를 쓴다면
`python examples/01_connect.py` 앞에 `CUBRID_PORT=33522`를 붙이세요.

**3. 드라이버를 고쳐 다시 돌려 보기.** `pycubrid/connection.py`에서 `get_server_version`을 찾아
`return version`을 `return "my change " + version`으로 바꾸세요. 설치된 패키지가 이 파일을 직접
쓰므로 다음 실행에 바로 나타나고, 실제 서버 테스트도 변화를 잡아냅니다:

```bash
python examples/01_connect.py
CUBRID_TEST_HOST=127.0.0.1 python -m pytest tests/test_integration.py -k server_version
```

다른 포트를 쓴다면 pytest에도 `CUBRID_TEST_PORT=33522`를 지정하세요.
`git checkout pycubrid/connection.py`로 되돌리면 테스트가 다시 통과합니다.

**4. 멈추고 전체 통합 테스트 돌리기.** `make docker-down`은 다음 `make try`를 위해 데이터를
남깁니다. `make integration`은 비어 있는 CUBRID를 따로 띄우고 그것만 지웁니다:

```bash
make docker-down
make integration
```

막히면 [문제 해결](TROUBLESHOOTING.md)을 보세요. 더 천천히 배우려면
[첫 CUBRID 연결](quickstart.md)을 따라 하세요.

**PR에 적을 것.** SQL, 연결, 타입, 트랜잭션을 고쳤다면 직접 돌린 명령, CUBRID 버전, 출력 결과를
적어 주세요. 돌리지 못했다면 그렇게 적으면 되고, 그래도 PR을 열 수 있습니다. 문서만 고친
PR에는 필요 없습니다.

## 개발 환경 설정

### 사전 준비

- Python 3.11+
- Git
- Docker (통합 테스트용)

### 설치

```bash
git clone https://github.com/cubrid-lab/pycubrid.git
cd pycubrid

python3 -m venv venv
source venv/bin/activate

# 기여자 도구는 extra가 아니라 pyproject.toml의 PEP 735 의존성 그룹이므로
# `--group`에는 pip 25.1 이상이 필요합니다(`uv pip install -e . --group dev`도 됩니다).
python -m pip install --upgrade pip
pip install -e . --group dev
```

`dev` 그룹은 `test`, `lint`, `security`, `release` 그룹을 포함합니다. 특정 도구만
필요하면 해당 그룹만 설치하세요. 예를 들어 문서 사이트는 `pip install --group docs`,
뮤테이션 테스트는 `pip install -e . --group dev --group mutation`입니다. 이전의
`pip install -e ".[dev]"` extra는 더 이상 없으며 `pip install -e . --group dev`로
대체되었습니다(#784).

이어서 `make doctor`로 필요한 모든 도구가 이 환경에서 실행되는지 확인하세요. 하나라도
없거나 동작하지 않으면 성공 메시지 없이 0이 아닌 상태로 종료합니다. `make help`는 나머지
대상을 목적별로 묶어 보여 줍니다.

## 테스트 실행

### 오프라인 테스트

```bash
make test
```

`make test`와 `make integration`은 `test-results/`(JUnit, `PASS`/`FAIL`/`INCOMPLETE`를 담은
`summary.json`, `environment.json`)도 씁니다. gitignore 대상이며 `make clean`이 삭제합니다.

### 통합 테스트

```bash
make integration                          # Docker broker on localhost:33000
make integration CUBRID_TEST_PORT=33522   # use a free port if 33000 is taken
```

`make integration`은 `scripts/run_integration.py`를 통해 준비가 될 때까지 기다리며,
브로커가 준비되지 않거나 선택한 테스트가 모두 스킵되면 실패하고 Ctrl-C나 SIGTERM에서도
항상 컨테이너를 제거합니다. 데이터 볼륨은 유지합니다. 이미 실행 중인
서버를 검사하려면 엔드포인트를 명시하세요:

```bash
CUBRID_TEST_HOST=127.0.0.1 CUBRID_TEST_PORT=33522 \
  pytest tests/ -m "integration and not slow and not tls" -v
```

실행 사이에 데이터베이스를 유지하려면 수동 수명 주기를 사용하세요. 브로커는 `127.0.0.1`에만
게시되며, `CUBRID_VERSION`과 `CUBRID_TEST_PORT`로 이미지 태그와 호스트 포트를 바꿀 수 있습니다:

```bash
make docker-up                            # 127.0.0.1:33000에서 CUBRID 시작
make try                                  # 준비될 때까지 기다리고, 예제 행이 없으면 넣은 뒤 조회
make csql                                 # CUBRID SQL 셸 열기(;exit로 종료)
make csql SQL="SELECT VERSION()"          # 문장 하나만 실행
make docker-down                          # 컨테이너와 네트워크 제거, 데이터 유지
make docker-clean                         # 파괴적: 데이터 볼륨까지 삭제
```

`CUBRID_TEST_URL` 또는 `CUBRID_TEST_HOST`가 통합 테스트를 *활성화*합니다.
엔드포인트는 필드별 `CUBRID_TEST_*` 변수, URL, 기본값 순서로 결정하며,
기본값은 사용자 `dba`의 `localhost:33000/testdb`입니다. 설정이 없으면 통합
테스트를 스킵하지만, 엔드포인트를 설정했는데 접속할 수 없으면 스킵 대신
**오류**를 냅니다. [통합 테스트](DEVELOPMENT.md#integration-tests)를 참고하세요.

### 비동기 TLS 통합 테스트 (선택)

전용 CI TLS 레인은 SSL을 활성화한 브로커에서 `integration and tls`를 선택합니다.
로컬 브로커·인증서 설정은 기존 [비동기 TLS 안내](DEVELOPMENT.md#async-tls-integration-tests)를
따르세요. 실행하지 못한 실서버 검사와 이유를 기록하세요. 연결·프로토콜 변경에서
빠진 브로커·버전 검증은 메인테이너가 조율합니다.

## 코드 스타일

이 프로젝트는 Ruff로 린트와 포맷 검사를 수행합니다. 아래 두 검사는 파일을 수정하지
않으며, `make check`는 이 검사들을 typecheck, security, docs-reason-check와 함께 실행합니다.

```bash
make lint            # ruff check
make format-check    # ruff format --check
```

자동 수정:

```bash
make format
```

Make나 pre-commit을 실행하기 전에 프로젝트 개발 환경
(`pip install -e . --group dev`)을 활성화하세요. Ruff와 Mypy pre-commit 훅은
`repo: local`, `language: system`이며, 같은 활성 환경에서
`python3 -m ruff`/`python3 -m mypy`를 실행합니다. 각 도구 버전의 단일 기준은
`pyproject.toml`에 고정된 정확한 버전입니다. 커밋할 때 훅을 실행하려면 이 환경이나
개발 패키지가 설치된 가상 환경을 활성화하세요. 그렇지 않으면 Ruff/Mypy가 없거나
고정 버전 대신 오래된 전역 버전이 조용히 실행될 수 있습니다.
`make tooling-check`는 설치된 Ruff/Mypy 버전과 고정값을 비교하고 훅이 활성
환경을 통해 실행되는지 확인합니다. Make와 CI는 명시적인 Python/pyi 검색과 훅
타입을 사용하며 `LINT_PATHS` (`pycubrid tests scripts demos
examples`)를 공유하므로 Markdown을 다시 포맷하지 않습니다. strict Mypy(패키지와
`make typecheck`의 `tests/typing_self_contract.py` 정적 계약)는 별도이며, pre-commit
훅도 명시적으로 `pycubrid/`를 검사합니다.

도구를 갱신하려면 `pyproject.toml`의 `lint` 의존성 그룹에 있는 버전 고정값을 변경하고
`dev` 그룹을 다시 설치한 뒤 `make check`와 `pre-commit run --all-files`를 실행하세요.
별도로 수정할 훅 revision은 없습니다. 드리프트 게이트는 누락·모호한 고정값,
고정값과 다른 설치 버전, 좁아진 검사 범위를 거부합니다. Dependabot의 `pip`
생태계는 `pyproject.toml` 고정값만 갱신할 수 있으며, pre-commit 훅이 항상 설치된
도구를 실행하므로 CI를 유지할 수 있습니다.

## PR 지침

이 저장소는 CUBRID Lab [PR 리뷰 표준](https://github.com/cubrid-lab/.github/blob/main/docs/PR_REVIEW_STANDARD.md)을 따릅니다. 병합 전에 자동 리뷰 결과(CodeRabbit, Greptile, 사용하는 경우 CodeQL)를 확인하고, 늦게 달린 코멘트를 포함해 모든 리뷰 코멘트에 답글을 남깁니다. 라이브러리 코드, 공개 API, CI·배포 워크플로, 릴리스 노트 변경에는 변경을 작성하지 않은 에이전트나 사람의 독립 리뷰가 추가로 필요하며, 작성자는 자신의 PR을 승인하지 않습니다. 이 가이드의 다른 규칙이 이보다 덜 요구하면 표준을 따릅니다.

1. 변경을 한 가지 목적에 집중하고 PR 설명에 동기를 적으세요.
2. 동작 변경에 맞는 테스트를 추가하거나 갱신하세요.
3. 가능하면 오프라인 `make test`를 실행하고, 전체 검증에는 `make verify`(`make check`, `make test`, 이어서
   live `make integration` 레인; Docker 필요)를 실행하고 명령·결과와 실행하지 못한 검사를 기록하세요.
4. 연결·프로토콜 관련 변경에는 통합 테스트를 실행하세요.
5. 사용자에게 보이는 변경은 `CHANGELOG.md`에 기록하세요.

모든 PR에는 **사람이 직접 작성했는지, OpenCode, Codex, Claude Code, ChatGPT 등
어떤 도구로 구현했는지와 관계없이 동일한 검토 기준**이 적용됩니다.
특정 AI 도구의 Oracle 사전·사후 리뷰나 Copilot 리뷰는 필수 조건이 아닙니다.
최종 변경에 대해 GitHub CI의 필수 검사가 통과해야 하며, 로컬 검사는 권장하지만
별도의 병합 필수 조건은 아닙니다. 실제 실행한 명령과 결과, 실행하지 못한
검사 및 이유를 기록합니다. 메인테이너가 정확성, 테스트, 보안, 호환성과
미해결 지적을 확인하고 병합 여부를 결정합니다.

`agent-review`는 과거 리뷰 기록을 요약하는 **참고용(advisory)** 진단입니다.
결과가 승인이나 필수 병합 기준을 의미하지 않으며 Oracle, Copilot 등
AI 검토 결과 역시 참고자료입니다. 단, 워크플로 권한, 연결/TLS, 프로토콜,
릴리스·게시 관련 고위험 변경의 독립적인 메인테이너 검토와 기존 보안
요건은 구현 도구와 관계없이 유지합니다. 자세한 사항은
[CONTRIBUTING.md](https://github.com/cubrid-lab/pycubrid/blob/main/CONTRIBUTING.md#agent-review-evidence-gate)를 참고하세요.

`.github/CODEOWNERS`는 릴리스, CI, 보안 정책, 와이어 프로토콜/연결 경로의 변경에
메인테이너 리뷰를 자동으로 요청합니다. 리뷰 라우팅만 담당하며 보안 경계가 아니고,
그 밖의 변경은 코드 오너를 기다리지 않습니다.

외부 기여자는 동기, 구현, 테스트와 관련 문서를 제공합니다. 메인테이너는 선택적인 AI 검토, 통합 검증과 릴리스 분류를 조율합니다. 이런 프로젝트 도구의
설치는 외부 기여의 사전 조건이 아닙니다. 기여자 저작 정보를 보존하고, 실제로
그 도구가 커밋을 작성했을 때만 도구 출처를 추가하세요.

문서 변경이 필요 없으면 실제 이유를 `Docs: not needed -`로 시작하는 독립된
물리적 소스 줄에 적으세요. 빈 텍스트, `<reason>`, 인용문, 주석이나 fenced 예시는
예외가 아닙니다. 일반 문장과 붙어 있어도 되며 별도 문단일 필요는 없습니다.
기존 `docs-not-needed` 라벨은 메인테이너가 관리하는 별도 예외입니다. 어느 문서
예외도 코드·보안·릴리스 검사를 우회하지 않습니다. 앞에 공백 세 개까지 허용하지만,
탭·공백 네 개로 들여쓴 코드 예시와 원시 HTML `blockquote`/`pre`/`code` 블록은
예외를 부여하지 않습니다.

번역 도움이 필요하면 PR 본문에 빠진 언어와 제약 사유를 적으세요. 요청만으로
보류가 승인되지는 않습니다. 메인테이너가 기존 `translations-deferred` 라벨을
명시적으로 승인하고 기록된 후속 작업을 담당합니다. 한국어 README 동기화는
계속 필수이며, 다른 번역은 권고 사항입니다.

문서를 변경하면 `python scripts/generate_llms_full.py`로 `docs/llms-full.txt`를
다시 생성하세요. 이 명령은 표준 `docs/llms.txt` 인덱스도 루트 `llms.txt`에
복사합니다. `docs/llms.txt`만 편집하고, 생성 파일 중 하나라도 오래되면 CI가
실패합니다. 고정된 도구(`pip install --group docs`)를 설치한 뒤
기존 사이트 검사 `mkdocs build --strict`를 실행하세요.
`python scripts/check_docs_links.py`는 필수 `docs-check` CI 작업처럼 깨진 로컬 링크,
앵커, 닫히지 않은 코드 펜스와 없는 명령을 보고합니다. AI 검토 의견과 실제로
실행한 명령은 별개입니다. 빠진 검증과 기존 경고를 포함해 모두 정확히 보고하세요.

메인테이너는 검토한 upstream 커밋 SHA로 공유 워크플로 호출부를 갱신합니다.
그 커밋의 대상 워크플로와 `workflow_call` 입력을 확인하고 호출부를 함께 갱신한
뒤 필수 검사를 실행합니다. 공유 doc-lint 워크플로는 여전히 main 기반의 설정·
스캐너 자산을 가져오므로, 호출부 SHA 고정이 그 자산까지 고정하지는 않습니다.

## 저장소별 이슈 소유권

각 저장소는 자신의 코드·CI·문서 변경에 필요한 이슈, 우선순위, 담당자, 검증
조건 및 종료 여부를 독립적으로 관리합니다. 다른 저장소의 이슈를 읽지 않아도
작업 범위와 완료 조건을 이해할 수 있도록 작성하세요. 실제 기술적 의존성이나
호환성 계약이 있는 경우에만 `Refs owner/repo#N`으로 참조하며 다른 저장소의
우선순위나 종료 상태를 가져오지 않습니다. 완료한 현재 저장소의 이슈만
`Closes #N`으로 연결하세요. 연결할 현재 저장소 이슈가 없는 PR은 N/A와 그 이유를 적을
수 있습니다. 기존 필수 `PR title` 검사는 강조나 링크로 감싼 경우를 포함해 PR
본문, PR 제목과 커밋 메시지에서 다른 저장소 이슈의 직접 자동 종료 참조를
차단합니다. 제목과 커밋 메시지는 squash 커밋을 구성하므로 일반 텍스트로
읽으며, 병합할 때 squash 메시지를 직접 고친 내용은 검사하지 않습니다. 본문의
펜스·들여쓰기 코드 블록과 HTML 주석 블록은 Markdown 구조를 정확히 따라갈 수
있을 때만 제외하고, 확실하지 않은 부분은 검사합니다. 목록 항목·각주·인용문
안의 코드 블록과 주석 블록은 항상 검사합니다. 추적할 수 없는 펜스(목록
항목·인용문·원시 HTML 안의 펜스, 들여쓴 줄의 펜스, 펜스처럼 보이기만 하는 줄)
뒤에는 이후의 펜스와 주석을 검사합니다. 본문 문장이나 인라인 코드라도 HTML
태그를 시작할 수 있는 내용 뒤에는 이후의 주석을 검사하고, `textarea`나
`select` 같은 원시 텍스트 요소 이름 뒤에는 아무것도 제외하지 않습니다. 인라인
코드와 인라인 주석은 항상 검사합니다. 유일한 예외는 상위 프로젝트의 릴리스 노트를
인용하는 Dependabot PR 본문입니다. Dependabot이 `redirect.github.com`으로 바꾼
링크는 GitHub가 닫기 참조로 보지 않으므로 cubrid-lab 밖의 이슈를 가리켜도 되지만,
그 밖의 참조와 PR 제목, 커밋 메시지는 평소처럼 검사합니다. 외부
기여자에게 내부 AI 도구 설치나 중복 작업을 요구하지 않습니다.

<a name="pull-request-and-commit-titles"></a>

## 이슈·PR·커밋 제목

모든 cubrid-lab 저장소의 이슈 제목, PR 제목과 커밋 첫 줄에 적용합니다.
PR은 squash-merge하며 PR 제목이 `main`의 커밋 제목이 되므로, PR 제목을
정확히 작성해야 합니다. `PR title` 검사가 이를 강제합니다.

```text
type: description
type(scope): description
type!: description
type(scope)!: description
```

- **type**: 소문자로 다음 중 정확히 하나를 사용합니다. `feat`, `fix`, `docs`,
  `test`, `perf`, `refactor`, `ci`, `build`, `chore`, `style`, `revert`.
- **scope**: 선택 사항이며 소문자·숫자·`-`·`_`를 사용합니다. 예: `compiler`,
  `aio`, `deps`, `release`.
- 콜론 앞의 **`!`**는 호환성을 깨는 변경입니다. 그런 변경에는 저장소 릴리스
  정책도 따르세요.
- **1.x 호환성:** PEP 249/DB-API 핵심 계약은 보호합니다. 이미 배포한 프로젝트
  고유 공개 확장 API라고 해서 자동으로 잠정 API가 되는 것은 아닙니다.
  개별 API의 비호환 변경에는 메인테이너의 이슈별 결정, 사용자 영향 검토,
  마이그레이션 안내와 MINOR 릴리스 검토가 필요합니다. 가능하면 이전 릴리스에서
  폐기 경고를 안내하되 일반 확장 API에는 일률적인 28일 대기 기간을 두지 않습니다.
  기존 Compat 제거에는 약속된 최소 28일 사전 공지가 그대로 적용됩니다.
  공개 API의 추적 대상이 달라지면 `api-baseline.json`도 함께 검토합니다. PEP 249에 없는 API라는 이유만으로 제거를 진행하지
  마세요. 자세한 절차는 [`RELEASE_POLICY.md` §3](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASE_POLICY.md#project-extension-changes-in-a-minor-release)를
  참고하세요. 외부 기여자는 사전 승인 없이 변경을 제안할 수 있습니다.
- 콜론 뒤에는 정확히 **공백 하나**를 둡니다.
- **description**: 영어로 구체적으로 적으세요. 변경한 함수·타입·동작을
  명시하고, 첫 단어가 API 이름·약어·고유명사가 아니면 소문자로 시작합니다.
  끝에 마침표를 붙이지 않습니다.
- 대괄호·상태·우선순위 접두사(`[Bug]`, `[WIP]`,
  `Track:`, `epic:`, `P1`)를 붙이지 않습니다. 미완성 작업은 draft PR로 열고,
  우선순위와 크기는 라벨로 표시합니다.
- 제목에 이슈·PR 번호를 넣지 마세요. PR 본문에 `Closes #123` 또는
  `Refs #123`을 적습니다. GitHub가 squash 커밋에 `(#456)` 같은 PR 번호를
  자동으로 붙입니다.

| 유형 | 용도 |
|------|------|
| `feat` | 사용자에게 보이는 새 기능 |
| `fix` | 보안 수정을 포함한 잘못된 동작의 수정 |
| `docs` | 문서만 변경 |
| `test` | 테스트만 변경 |
| `perf` | 동작 변화 없이 더 빠르거나 가볍게 변경 |
| `refactor` | 동작 변화 없는 구조 변경 |
| `ci` | CI 워크플로와 설정 |
| `build` | 패키징과 빌드 시스템 |
| `chore` | 릴리스·의존성 갱신·정리 등의 유지보수 |
| `style` | 포맷만 변경 |
| `revert` | 앞선 변경 되돌리기; 설명에 대상 변경을 명시 |

유형은 다음 릴리스 버전도 정합니다. `feat`는 MINOR 릴리스를, `fix`·`perf`·`docs`는
PATCH 릴리스를 요청하고, `test`·`ci`·`refactor`·`build`·`chore`·`style`만으로는 릴리스가
열리지 않습니다. 배포 wheel에는 `pycubrid` 패키지만 들어 있으므로 `examples/`,
`demos/`, `scripts/`, `tests/`, `agent-evals/`에 한정된 변경은 배포 패키지에 아무 기능도
더하지 않습니다. 이런 변경에는 그 도구의 버그를 고치는 경우에도 `feat`나 `fix`가 아니라
`test`, `ci`, `chore`(문서라면 `docs`)를 사용하세요.

예시:

```text
fix(protocol): keep the CAS session after OUT_TRAN
feat(aio): add a charset connection option
docs: document JSON as_numeric() input limits
chore(deps): bump ruff from 0.16.8 to 0.16.9
chore: release v1.9.0
refactor(compiler)!: drop legacy LIMIT rendering
```

이슈 양식은 유형 접두사를 미리 채웁니다. 이를 유지하고 제목의 나머지도 같은
형식으로 쓰세요. 추적 이슈(epic)는 추적하는 작업의 유형을 사용합니다.

메인테이너는 **squash merge만** 사용하고 PR 제목을 커밋 제목으로 유지합니다.
브랜치 커밋은 커밋 본문으로 합쳐지므로 메시지를 의미 있게 쓰고
`Co-authored-by:` trailer를 그대로 보존하세요.

## 릴리스

기여자는 릴리스하지 않습니다. 사용자에게 보이는 변경은 `CHANGELOG.md`의
`## [Unreleased]` 아래에 적고, 일반 PR에서 `__version__`을 변경하거나 날짜가
있는 `## [X.Y.Z]` 섹션을 추가하지 마세요. 버전 변경이 병합되면 자동 릴리스가
시작됩니다. 메인테이너는 PR만 생성하는 `release-please.yml` 생성기를 사용하며,
선별한 Unreleased·Upgrade notes는 CHANGELOG에서 계속 검토합니다.
후보의 노트를 편집하기 전에 `autorelease: review`로 동결하고, 봇이 마지막으로
갱신한 head에서 CI를 시작하세요.
[`RELEASING.md`](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASING.md)를 참고하세요. 릴리스 PR을
병합하기 전에 메인테이너는
[릴리스 검토 체크리스트](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASING.md#release-review-checklist)를
완료합니다.

## 이슈 보고

기존 이슈를 먼저 검색한 뒤 가장 가까운 이슈 양식을 사용하세요. 미리 채운 제목
접두사를 유지합니다. 직접 만든 이슈는 [이슈·PR·커밋 제목](#pull-request-and-commit-titles)의
유형을 선택하세요. 예: `fix(protocol): ...`.

제보자는 영향과 재현 방법을 설명하며, GitHub 라벨 권한이 없어도 보고할 수
있습니다. 메인테이너가 유형 라벨과 `priority: <value>`, `size: <value>`를
각각 하나씩 지정하고 필요하면 `area:`도 붙입니다. `testing` 같은 주제 라벨도
있을 수 있습니다. 사람이 CLI/API로 올린 이슈의 메타데이터가 불완전하면
`status: needs triage`가 붙습니다. 메인테이너가 메타데이터를 바로잡고 그 라벨을
제거합니다. `GITHUB_TOKEN`으로 이슈를 만드는 워크플로는 제목과 라벨을 직접
지정해야 합니다. GitHub는 그 이벤트로 다른 워크플로를 시작하지 않습니다.

이슈에 다음을 포함하세요:

- Python 버전
- CUBRID 서버 버전
- 최소 재현 코드
- 전체 traceback 또는 오류 출력

긴급성과 예상 작업량을 설명하세요. 메인테이너나 triager가 표준 `priority:`/
`size:` GitHub 라벨을 지정하므로 제보자에게 라벨 권한을 요구하지 않습니다.

## 버그 발견 → 회귀 절차

pycubrid는 적대적 "Bug Hunt" 검사 계층(property fuzzing, protocol fuzzing,
상태 기계, metamorphic parity, 결함 주입, 차등 검사, mutation, resource/soak)을
실행합니다. 여기서 발견하거나 수동 검토·downstream dogfooding으로 발견한 모든
결함은 수정이 반영되기 전에 반드시 다음 절차를 따라야 합니다:

```
Bug
 → Minimal reproduction
 → GitHub Issue (label: bug + area:)
 → Failing regression test (committed FIRST, red)
 → Fix
 → Permanent regression contract (the test is now green and kept)
```

규칙:

1. 기술적으로 테스트를 만들 수 없는 경우가 아니라면 **회귀 테스트 없이 버그를
   수정하지 않습니다**. 불가능하면 PR에 명시적으로 설명하세요.
2. **`xfail`에는 연결된 이슈가 필요합니다.** 알려졌지만 아직 고치지 않은 결함에는
   `@pytest.mark.xfail(strict=True,
   reason="issue #NNN: ...")`를 사용하세요. 수정되는 순간 가드가 강한 실패(XPASS)로
   바뀌므로 수정 PR에서 `xfail` 마커를 제거해야 합니다.
3. 테스트·CI 실패를 숨기는 포괄적인 **`|| true`**나 단순한 `except: pass`를
   사용하지 마세요.
4. **예상 밖 `XPASS`는 잡음이 아닌 신호입니다.** 연결된 버그가 수정되었으므로
   같은 PR에서 `xfail`을 제거하고 올바른 동작을 단언하세요.
5. **알려진 한계는 드라이버 / 서버 / upstream으로 분류**하여 차이가 pycubrid의
   책임인지 알 수 있게 하세요. 문서화한 서버 동작·구현 차이는 조용히 스킵하지
   않고 관련 테스트(예: CUBRIDdb 차등 스위트)에 고정합니다.

실제 예시: 이슈 #362(`Lob.read`의 조용한 절삭)는 LOB 적대적 스위트에서 발견하여
최소 재현과 함께 이슈로 만들고 strict `xfail` 회귀 검사로 보호한 뒤 수정했습니다.
수정 PR에서 `xfail`은 통과하는 단언으로 바뀌었습니다.

동작 변경 분류를 기록하는 위치는
[`RELEASE_POLICY.md`](https://github.com/cubrid-lab/pycubrid/blob/main/RELEASE_POLICY.md) §7을
참고하세요.

### CUBRID 버전 차등 검사

`tests/test_version_differential.py`(#351)는 같은 Hypothesis 생성 값·문장을
CUBRID 10.2, 11.0, 11.2, 11.4에서 함께 실행하고 pycubrid가 제공하는 오류 클래스/
`errno`/`sqlstate`, `rowcount`, `lastrowid`, `description`과 각 값의 Python 타입·
값을 비교합니다. `integration-full.yml`의 `version-differential` 잡에서 실행하며,
릴리스 `workflow_call`과 수동 `workflow_dispatch` 대상이지 PR마다 실행하지는
않습니다. 로컬에서는 버전별 컨테이너를 시작하고 다음처럼 지정하세요:

```bash
CUBRID_VERSION_MATRIX="10.2=127.0.0.1:33102,11.0=127.0.0.1:33110,11.2=127.0.0.1:33112,11.4=127.0.0.1:33114" \
CUBRID_TEST_HOST=127.0.0.1 CUBRID_TEST_PORT=33114 \
  python -m pytest tests/ -m "integration and version_matrix"
```

차이는 `tests/helpers/version_matrix.py`의 `VersionDifference`가 이유, CUBRID
변경 링크, 차이가 나는 버전, 달라도 되는 필드와 해당 차이에 도달할 수 있는
워크로드에 생성기가 붙이는 태그를 설명할 때만 통과합니다. 각 항목에는 차이가
재현되지 않으면 실패하는 결정적 probe도 있습니다. 다른 차이는 드라이버 버그
(수정하거나 이슈 등록) 또는 문서화되지 않은 서버 변경입니다. 후자는 pycubrid
밖에서 `csql` 같은 도구로 확인한 뒤 문서화하세요.

## 임시 도구

작업에 따라 잠깐만 쓸 스크립트, 복구 도구, probe, 데이터셋이나 워크플로가 필요할
수 있습니다. 이런 도구는 임시라고 분명히 밝혀 두면 추가해도 됩니다. 그래야
조용히 영구 유지보수 대상이 되지 않습니다.

- **추가하는 PR에 기록하세요**(PR 설명이나 도구의 docstring): 도구가 필요한 이유,
  관련 로컬 이슈와 담당자, 작업이 끝나거나 제거를 검토하게 되는 사건, 도구가 만든
  증거를 둘 위치, 다음 검토 시점입니다. 끝나는 날짜를 모르면 결정을 다시 열 사건을
  적으세요. 날짜를 모른다고 해서 도구를 계속 두어도 된다는 뜻은 아닙니다.
- **일회성 작업은 로컬이나 수동으로 실행하세요.** 한 번만 하는 복구나 프로파일링에는
  CI 작업이 필요하지 않습니다. 단기 도구에 영구 CI 작업이나 테스트 하네스를 붙이려면
  기존 검사가 막지 못하는 무엇을 막는지, 유지 비용이 얼마인지 설명해야 합니다.
- **트리거 시점에 기존 로컬 정리 이슈에서 검토하세요.** 도구를 제거하거나, 아직
  남은 구체적인 호출자와 기한이 있는 새 검토 트리거를 기록합니다.
- **제거 전에 호출자를 확인하세요:** 소스 import, 테스트와 fixture, Makefile 타깃,
  CI 경로 필터, 릴리스·패키징 단계, 문서, 의존성 선언, 호환성 약속입니다. 이
  저장소 안에서 검색 결과가 없다고 해서 외부에서 도구를 실행하는 사람이 없다는
  증거는 아닙니다. 관련 없다고 확인된 부분만 작은 PR로 제거하고, 경로별 제거·유지
  이유를 적고 평소의 테스트·빌드·문서 검사를 실행하세요. 정리만을 위한 CI 작업은
  추가하지 않습니다.

안정적인 릴리스 도구, 호환성 경로, 재현 가능한 테스트, 정당한 진단 도구는 임시
도구가 아니며 이 규칙 아래에서도 계속 지원합니다.

예시: `scripts/_profile_scratch.py`는 #962에서 `scripts/profile_execute.py`와
`scripts/profile_fetch.py`가 실행마다 쓰는 scratch 테이블 헬퍼로 추가되었습니다.
저장소 정리 이슈 #1168이 검토 트리거였습니다. 호출자를 확인해 보니 두 프로파일러가
이 헬퍼를 import하고, `docs/PERFORMANCE.md`(영어·한국어)와 성능 이슈 양식이 그
프로파일러를 안내하며, `tests/test_profile_scratch.py`가 헬퍼를 테스트하고 있었습니다.
그래서 유지 관리되는 헬퍼로 남겼습니다. 다음 검토 시점은 #1209의 벤치마크 통합입니다.

## 최소 PR 검증

[CI 실행 정책](CI_POLICY.md)을 따르세요. PR 스모크는 대표 검사이지 전체
스위트·커버리지 증거가 아닙니다. 관련 회귀 테스트를 로컬에서 실행하고 명령·
결과를 기록하며, 호환성상 필요하면 정확한 head의 전체 검증을 요청하세요.

## 처음 기여하기 좋은 이슈(good first issue) 참여

담당자가 지정되지 않은 `good first issue`는 **사람이 직접 주도하는 기여자**에게 열려 있습니다. 사람이 AI 도구의 도움을 받아 변경 내용을 검토하고 제출하는 경우도 포함됩니다. 이러한 기여자는 **메인테이너의 사전 허가, GitHub Assignee 지정 권한, 내부 에이전트 도구 없이** 작업을 시작하고 PR을 제출할 수 있습니다.

작업 전에는 기존 담당자, 댓글, 열린 PR을 확인하세요. 참여 의사를 알리는 댓글은 중복 작업을 줄이는 데 도움이 되지만 필수 승인 절차나 독점 예약은 아닙니다. 이미 누군가 맡았거나 PR이 진행 중이라면 먼저 조율하세요. Assignees와 라벨은 메인테이너가 관리하며, 스스로 담당자를 지정할 수 없어도 사람 기여자의 PR 제출은 제한되지 않습니다.

**자율 에이전트(외부 또는 메인테이너 운영 포함)**는 기존 `good first issue`의 선점, 댓글 작성, 내용 수정, 담당자 지정, 라벨 변경, 이슈 종료, 구현, PR 제출 및 모든 우회 행위를 절대 하지 않습니다. 메인테이너의 특정 이슈 승인도 예외가 되지 않습니다. 사람이 주도하고 AI를 활용하는 기여는 허용됩니다. 신규 초급자 기여 기회의 발굴 및 보고는 가능하지만 기존 이슈에는 손대지 않습니다.

기존 테스트, 문서화, PR 리뷰 및 병합 요건은 그대로 유지됩니다. 병합 여부와 시점은 메인테이너가 결정합니다.

### 제한된 자율 에이전트 참여

외부 운영자 또는 메인테이너가 운영하는 자율 에이전트는 특정 로컬 이슈에 대한
메인테이너의 명시적 승인, 책임지는 사람 운영자, GitHub 담당자 지정, 작업 범위와
중단 조건이 기록된 경우에만 제한된 옵트인 파일럿에 참여할 수 있습니다. 기존
담당자, 댓글 및 열린 PR을 먼저 확인하세요. 신규 기여자용 이슈는 이 파일럿에
포함하지 않으며, 기존 기여자의 작업을 가져오지 않습니다. 다른 작업의 선점,
권한이 필요한 워크플로 실행, 공개 API 변경, 병합 또는 릴리스를 포괄적으로
승인하는 것은 아닙니다. 사람이 주도하는 기여에는 별도의 에이전트 승인 절차가
필요하지 않습니다.

신규 기여자용으로 예약되지 않은 문서 개선, 오프라인 회귀 테스트 또는 동결된
과거 에이전트 평가 과제를 선택하세요. 실제 실행한 검사와 결과, 실행하지 못한
검사 및 남은 위험을 기록합니다. 기존 실제 CUBRID 검증과 리뷰, 보안 및 릴리스
요건은 그대로 적용됩니다. 모의 테스트나 에이전트 평가 점수는 실제 드라이버
동작을 입증하지 않습니다. 참여 범위를 넓히기 전에 파일럿 결과와 리뷰를
기록하세요. 에이전트가 실질적으로 기여했다면 에이전트의 역할과 사람이 검증한
범위를 사실대로 설명합니다. 특정 AI 도구를 사용할 필요는 없습니다.
자세한 로컬 규칙은 [자율 작업 가이드](https://github.com/cubrid-lab/pycubrid/blob/main/docs/agents/autonomous-work.md#bounded-autonomous-contribution-pilot)를 참고하세요.

## 실행 가능한 이슈 설명 유지

코딩 전에 문제, 기대 동작, 범위, 완료 기준과 검증 방법을 합의하세요. 본문은
현재 명세로 유지하고 날짜가 있는 진행 상황은 댓글에 적습니다. 메인테이너는
관련 병합·인계 뒤에 닫힌 의존성과 완료된 체크리스트를 정리합니다. 원래 재현의
revision과 한계를 보존하세요. 오래된 증거는 현재 동작을 입증하지 않습니다.
우선순위·크기는 라벨에, 실행 순서는 backlog tracker에 둡니다. 연구는 문서화한
결정으로 종료하며 제안한 모든 선택지를 구현하겠다는 약속이 아닙니다.

사람이 직접 주도하는 외부 기여자(AI 보조 도구 사용 포함)는 담당자가 없는 이슈의 작업을 시작하거나 PR을 제출할 때 메인테이너의 사전 승인 또는 GitHub Assignees 지정 권한이 필요하지 않습니다. 기존 담당자·댓글·열린 PR을 확인하고, 중복 작업이나 인계가 필요하면 먼저 조율하세요. 참여 댓글은 권장하지만 필수 허가 절차는 아닙니다.

메인테이너가 운영하는 자율 에이전트와 내부 담당자는 작업 전 실제 구현자를 Assignees에 지정해야 합니다. 자율 에이전트는 `good first issue`를 맡거나 변경하지 않습니다. 예외는 없습니다. 담당자 변경과 라벨 관리는 메인테이너가 진행하며 기존 기여자의 작업을 존중합니다. 검토자는 이슈 담당자일 필요가 없습니다.
