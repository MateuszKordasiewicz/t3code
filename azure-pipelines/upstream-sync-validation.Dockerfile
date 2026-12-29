FROM docker.io/library/ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential ca-certificates curl git jq libatomic1 libnss-myhostname openssh-client patchelf python3 \
      libasound2t64 libatk1.0-0t64 libatk-bridge2.0-0t64 libatspi2.0-0t64 \
      libcups2t64 libdbus-1-3 libdrm2 libgbm1 libnspr4 libnss3 libx11-6 \
      libxcomposite1 libxdamage1 libxext6 libxfixes3 libxkbcommon0 libxrandr2 \
      fonts-liberation libpango-1.0-0 libcairo2 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 21001 --home-dir /work --create-home candidate \
    && install -d -o candidate -g candidate /work/source /work/source/.git /work/tmp /work/extracted
COPY --chmod=0444 linux-server-build.sh /usr/local/lib/t3-linux-server-build.sh
USER 21001:21001
WORKDIR /work
