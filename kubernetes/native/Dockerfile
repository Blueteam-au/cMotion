FROM debian:sid-slim
RUN apt-get update -qq && apt-get install -y --no-install-recommends criu=4.3.1-1 sqlite3 && rm -rf /var/lib/apt/lists/*
COPY --chmod=0755 motion /motion
ENTRYPOINT ["/motion"]
