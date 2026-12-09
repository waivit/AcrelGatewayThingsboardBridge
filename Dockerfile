# Acrel Gateway -> ThingsBoard bridge. Stdlib only, so no pip install step.
FROM python:3.12-slim

LABEL app=acrel-bridge

# GIT_REV is passed in by deploy.sh. main.py falls back to reading .git/HEAD
# when git is missing, so writing the bare commit hash there makes the startup
# banner report the real revision instead of "unknown".
ARG GIT_REV=unknown

# Unbuffered output so log lines reach `docker logs` immediately.
# TZ as a POSIX string: the slim image has no tzdata, and this keeps log
# timestamps in Thai time (+07:00) like the old nohup deployment.
ENV PYTHONUNBUFFERED=1 \
    TZ=ICT-7

WORKDIR /app
COPY main.py .
RUN mkdir .git && echo "$GIT_REV" > .git/HEAD \
    && useradd --system --no-create-home bridge
USER bridge

ENTRYPOINT ["python", "main.py"]
