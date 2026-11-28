ARG BASE=python:3.12-alpine
FROM ${BASE}
RUN adduser -D -u 1000 sandbox
COPY run.py /opt/evohelix/run.py
USER 1000:1000
CMD ["sleep", "infinity"]
