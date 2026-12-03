"""ADR-45 전처리 2단계 — AWS 쪽 글(Stack Overflow · boto · aws-cli · s3fs)의 줄에 라벨 붙이기 (2026-12-03).

기준 = 줄(사용자 결정 12/03): 「우리 학습 Pod에서 이 줄이 찍혔다면 무엇이 고장인가」.
글의 실제 원인은 대부분 글쓴이의 설정 실수지만, 우리 Pod에서는 저장소 · 인증을 플랫폼이 넣어 주므로 같은 줄은 infra다.
  infra = 자격 증명 · 권한 · 엔드포인트 연결 · 없는 버킷/객체 · 조절(throttle) · 서버 오류
  app   = 요청을 잘못 만든 경우(인자 검증 · 잘못된 요청 형식)
아래 목록에 없는 줄은 버린다(추측으로 붙이지 않는다). 버린 오류 코드는 끝에 찍는다.
오류 코드 가운데 어제 AWS 문서와 대조한 것은 build_dataset.py의 AWS_ERRORS에 있고, 그 밖의 코드는 실제 글에 찍힌 것을 뜻으로 나눴다.
실행: python3 -I label_aws.py   → work/aws-samples.jsonl
"""
import collections
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = os.path.join(HERE, "work")
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "classifier"))
from classifier.normalize import normalize  # noqa: E402

INFRA_CODES = {
    # 권한 · 자격 증명
    "AccessDenied", "AccessDeniedException", "403", "AllAccessDisabled", "NotSignedUp", "ExpiredToken", "ExpiredTokenException",
    "InvalidAccessKeyId", "InvalidToken", "InvalidSecurity", "TokenRefreshRequired", "InvalidClientTokenId", "UnrecognizedClientException",
    "SignatureDoesNotMatch", "RequestTimeTooSkewed",
    # 없는 대상
    "NoSuchBucket", "NoSuchKey", "NoSuchUpload", "NoSuchVersion", "404", "ResourceNotFoundException",
    # 조절 · 서버 쪽
    "SlowDown", "ThrottlingException", "Throttling", "ProvisionedThroughputExceededException", "RequestLimitExceeded", "RequestTimeout",
    "InternalError", "InternalServerError", "ServiceUnavailable", "500", "503",
}
APP_CODES = {"InvalidRequest", "InvalidArgument", "MissingContentLength", "InvalidDigest", "EntityTooLarge", "KeyTooLongError",
             "MalformedXML", "ValidationException", "400", "413"}
INFRA_EXC = re.compile(r"\b(?:NoCredentialsError|PartialCredentialsError|CredentialRetrievalError|MetadataRetrievalError|"
                       r"EndpointConnectionError|ConnectTimeoutError|ReadTimeoutError|ConnectionClosedError|ProxyConnectionError)\b|"
                       r"Unable to locate credentials|Could not connect to the endpoint URL")
APP_EXC = re.compile(r"\bParamValidationError\b|Parameter validation failed")
CODE = re.compile(r"An error occurred \(([\w.]+)\)")
# 오류가 아닌 줄 · 스택 줄
JUNK = re.compile(r"DEBUG|\bINFO\b|site-packages/|^\s*File |Traceback|\b(?:raise|except|return|assert) |\.py\b.* in |^<TS> |"
                  r"^\s*(?:el)?if |==|\blogg(?:er|ing)\w*\.|\.(?:info|error|warning|debug)\(|\bprint\(|^\d+\s{2,}|^(?:ERROR|FAILED) tests/")
# 본문 문장 안에 붙여 넣은 오류: 오류가 시작하는 낱말 앞에 문장(낱말 4개 이상)이 있으면 오류부터 자른다
START = re.compile(r"[\w.]*(?:botocore|boto3)\.exceptions\.\w+|An error occurred \(|Could not connect to the endpoint URL|Unable to locate credentials")
# 평가 전용 문구(build_dataset.py HELD_OUT과 같다): 표시만 하고, 넣을지는 데이터셋을 만들 때 정한다
HELD_OUT = re.compile(r"AccessDenied|\(403\)|Forbidden")


def is_aws(p):
    return p["source"] == "so" or (p["source"] == "github" and p["meta"]["repo"].split("/")[0] in ("boto", "aws", "fsspec"))


def trim(raw: str) -> str:
    m = START.search(raw)
    if m and len(re.findall(r"[A-Za-z]{2,}", raw[:m.start()])) >= 4 and not re.search(r"[:=/]\s*$|failed", raw[:m.start()]):
        return raw[m.start():].strip("\"'`*() ")
    return raw


def label(raw: str):
    if JUNK.search(raw):
        return None, "junk"
    codes = CODE.findall(raw)
    if codes:
        c = codes[-1]          # S3UploadFailedError(... An error occurred (X) ...)처럼 겹치면 안쪽 코드
        return ("infra", f"code:{c}") if c in INFRA_CODES else ("app", f"code:{c}") if c in APP_CODES else (None, f"code?:{c}")
    if APP_EXC.search(raw):
        return "app", "exc:param"
    m = INFRA_EXC.search(raw)
    if m:
        return "infra", "exc:" + m.group(0).split()[0]
    return None, "no-rule"


stats, dropped, seen, out = collections.Counter(), collections.Counter(), set(), []
for line in open(os.path.join(WORK, "posts.jsonl"), encoding="utf-8"):
    p = json.loads(line)
    if p["skip"] or not is_aws(p):
        continue
    for c in p["candidates"]:
        raw = trim(c["raw"])
        lab, rule = label(raw)
        if lab is None:
            stats["drop:" + rule.split(":")[0]] += 1
            if rule.startswith("code?"):
                dropped[rule[6:]] += 1
            continue
        text = normalize(raw).strip()
        if (p["id"], text) in seen:
            continue
        seen.add((p["id"], text))
        out.append({"source": "pod", "text": text[:600], "context": [], "label": lab, "origin": p["source"], "run_id": p["id"],
                    "rule": rule, "held_out": bool(HELD_OUT.search(text)), "local_s3": "local-s3" in p["stack"]})
        stats[lab] += 1
with open(os.path.join(WORK, "aws-samples.jsonl"), "w", encoding="utf-8") as f:
    for s in out:
        f.write(json.dumps(s, ensure_ascii=False) + "\n")
print(dict(stats))
print("글 수", len({s["run_id"] for s in out}), "서로 다른 줄", len({s["text"] for s in out}), "held_out", sum(s["held_out"] for s in out))
print("규칙별", collections.Counter(s["rule"] for s in out).most_common())
print("버린 코드", dropped.most_common())
