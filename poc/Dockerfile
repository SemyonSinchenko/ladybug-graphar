# GraphAr v2 POC image: Ladybug + duckdb-graphar over one GraphAr v2 dataset.
#
#   git clone --recursive -b <branch> <repo> ladybug-graphar && cd ladybug-graphar
#   docker build -f poc/Dockerfile -t graphar-v2-poc .
#   docker run --rm -it graphar-v2-poc               # runs poc/demo.sh, then a shell
#
# Ubuntu 26.04 ships Arrow 26 (with Parquet/Dataset/Acero/S3), so no extra repositories are needed.
FROM ubuntu:26.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build ccache git curl ca-certificates python3 \
        libssl-dev zlib1g-dev \
        libarrow-dev libparquet-dev libarrow-dataset-dev libarrow-acero-dev libarrow-s3-dev \
        libboost-json-dev libboost-thread-dev libboost-random-dev libboost-log-dev libboost-filesystem-dev \
        tree less \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /poc
COPY . /poc
RUN JOBS="$(nproc)" poc/build.sh

CMD ["bash", "-c", "poc/demo.sh /data/social; echo; echo 'Dataset: /data/social. Tools: build/graphar-v2, build/poc/duckdb, build/ladybug/tools/shell/lbug'; exec bash"]
