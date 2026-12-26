# producer와 consumer가 같이 쓰는 이미지. 실행할 모듈은 매니페스트의 command로 고른다.
FROM python:3.12-slim

# 버퍼링 없이 바로 로그를 쓴다(kubectl logs에 즉시 보임). .pyc를 만들지 않는다.
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
# 의존성을 먼저 설치해 코드만 바뀔 때는 이 층을 다시 쓰게 한다(빌드가 빨라진다).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY common/ common/
COPY producer/ producer/
COPY consumer/ consumer/
COPY meter/ meter/

# root로 돌지 않는다.
USER 1000
