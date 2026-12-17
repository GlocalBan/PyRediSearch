FROM python:3.13-slim AS build
WORKDIR /build
COPY src/pyredisearch/ /build/pyredisearch/
RUN python -m compileall -q pyredisearch && python -m pyredisearch --help

FROM python:3.13-slim AS runtime
WORKDIR /app
COPY --from=build /build/pyredisearch/ /app/pyredisearch/
RUN mkdir /data && chown 10001:10001 /data
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
USER 10001:10001
EXPOSE 6379
VOLUME ["/data"]
HEALTHCHECK --interval=10s --timeout=3s --retries=4 CMD ["python","-c","import socket; s=socket.create_connection(('127.0.0.1',6379),2); s.sendall(b'*1\\r\\n$4\\r\\nPING\\r\\n'); assert s.makefile('rb').readline()==b'+PONG\\r\\n'"]
ENTRYPOINT ["python", "-m", "pyredisearch", "--host", "0.0.0.0", "--aof", "/data/appendonly.aof"]
